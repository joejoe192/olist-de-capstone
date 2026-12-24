import os
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
ITEMS_FILE = DATA_DIR / "olist_order_items_dataset.csv"
ORDERS_FILE = DATA_DIR / "olist_orders_dataset.csv"

KEY = ["order_id", "order_item_id"]
REQUIRED = ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]
NUMERIC = ["order_item_id", "price", "freight_value"]


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


# =====================================================================
# The check library (this is what students write)
# =====================================================================
class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


@dataclass
class CheckResult:
    name: str
    severity: str      # "error" or "warn"
    bad_rows: int


def check_not_empty(df):
    return CheckResult("not_empty", "error", 1 if len(df) == 0 else 0)


def check_unique(df, cols):
    bad = int(df.duplicated(subset=cols, keep=False).sum())
    return CheckResult(f"unique({','.join(cols)})", "error", bad)


def check_not_null(df, col):
    return CheckResult(f"not_null({col})", "error", int(df[col].isna().sum()))


def check_range(df, col, lo, hi, severity="warn"):
    bad = int((~df[col].between(lo, hi)).sum())   # NaN = bad
    return CheckResult(f"range({col})", severity, bad)


def check_known(df, col, valid_ids):
    bad = int((~df[col].isin(valid_ids)).sum())
    return CheckResult(f"known({col})", "error", bad)


def check_schema(df):
    """Fail fast: without the columns, no other check makes sense."""
    missing = [c for c in REQUIRED if c not in df.columns]
    not_num = [c for c in NUMERIC if c in df.columns
               and not pd.api.types.is_numeric_dtype(df[c])]
    if missing or not_num:
        raise DataQualityError(f"schema: missing={missing} not_numeric={not_num}")


def run_all_checks(items, valid_order_ids):
    """Run EVERY check first. Decide afterwards."""
    return [
        check_not_empty(items),
        check_unique(items, KEY),
        check_not_null(items, "order_id"),
        check_known(items, "order_id", valid_order_ids),
        check_range(items, "price", 0.01, 10000),
        check_range(items, "freight_value", 0, 1000),
    ]


def show(results):
    print(f"{'check':<34}{'severity':<10}{'bad_rows':>10}  result")
    for r in results:
        print(f"{r.name:<34}{r.severity:<10}{r.bad_rows:>10,}  "
              f"{'PASS' if r.bad_rows == 0 else 'FAIL'}")


def decide(results):
    """Results first, decisions later: errors stop the run, warnings are recorded."""
    warned = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "warn" and r.bad_rows > 0]
    failed = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "error" and r.bad_rows > 0]
    if warned:
        print(f"\nWARN (recorded, run continues): {'; '.join(warned)}")
    if failed:
        raise DataQualityError("; ".join(failed))
    print("\nAll error checks passed -> safe to load")


# =====================================================================
# STEP 1 · assert vs raise  (slide 5)
# =====================================================================
def step1():
    title("STEP 1 · assert vs raise")
    df = pd.DataFrame({"price": [59.9, None, 10.0]})
    print(df, "\n")

    print("assert version:")
    try:
        assert df["price"].notna().all(), "null prices"
        print("  -> passed?! (Python is running with -O: asserts are removed)")
    except AssertionError as e:
        print(f"  -> AssertionError: {e}")

    print("raise version:")
    try:
        n = int(df["price"].isna().sum())
        if n > 0:
            raise DataQualityError(f"not_null(price): {n} rows")
    except DataQualityError as e:
        print(f"  -> DataQualityError: {e}")

    print("\nNow run:  python -O scripts/checks_lab.py 1")
    print("The assert disappears, the raise still stops the bad data.")
STEPS = {"1": step1}

if __name__ == "__main__":
    chosen = sys.argv[1:] or list(STEPS)
    for s in chosen:
        STEPS[s]()