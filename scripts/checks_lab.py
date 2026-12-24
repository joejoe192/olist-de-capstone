"""
Week 10 · Day 2 · LAB — Checks in Python (slides 5–9)
---------------------------------------------------------------------
Run one step at a time while you teach:

    python scripts/checks_lab.py 1     # assert vs raise
    python scripts/checks_lab.py 2     # print vs return: CheckResult
    python scripts/checks_lab.py 3     # keep=False counts every copy
    python scripts/checks_lab.py 4     # between() and NaN
    python scripts/checks_lab.py 5     # schema check (fail fast)
    python scripts/checks_lab.py 6     # all checks on the REAL file
    python scripts/checks_lab.py 7     # break a copy, run all checks, then decide

    python scripts/checks_lab.py       # all steps

Files (same folder as the Week 5 ETL): data/raw/olist_order_items_dataset.csv
                                        data/raw/olist_orders_dataset.csv
The original files are only READ. Step 7 breaks a copy in memory.
"""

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


# =====================================================================
# STEP 2 · print vs return  (slide 6)
# =====================================================================
def step2():
    title("STEP 2 · a check returns a result, it does not print")
    df = pd.DataFrame({"order_id": ["a", "a", "b"], "order_item_id": [1, 1, 1]})

    def check_unique_print(df, cols):          # the WRONG way
        bad = int(df.duplicated(subset=cols, keep=False).sum())
        print(f"  found {bad} duplicate rows")

    print("print version:")
    result = check_unique_print(df, KEY)
    print(f"  what did we get back? {result}   <- nothing to store, nothing to decide on")

    print("\nreturn version:")
    result = check_unique(df, KEY)
    print(f"  {result}")
    print(f"  result.bad_rows = {result.bad_rows}  -> we can store it, count it, decide on it")


# =====================================================================
# STEP 3 · keep=False counts every copy  (slide 6)
# =====================================================================
def step3():
    title("STEP 3 · keep=False counts every copy of a duplicate")
    df = pd.DataFrame({"order_id": ["a", "a", "b", "a","c", "c", "c"],
                       "order_item_id": [1, 1, 1,1, 1, 1, 1]})
    show_df = df.assign(#adds the two answers as new columns, so you can see them side by side
        keep_first=df.duplicated(subset=KEY, keep="first"),#"first"	The first copy is the original (False). Every later copy is True.

        keep_false=df.duplicated(subset=KEY, keep=False))#No copy is treated as original. Every copy is True.
    print(show_df, "\n")
    print(f"keep='first' -> {int(show_df.keep_first.sum())} rows  (only the extra copies)")
    print(f"keep=False   -> {int(show_df.keep_false.sum())} rows  (every row involved)")
    print("\nWe use keep=False: it shows every row someone must look at.")


# =====================================================================
# STEP 4 · between() and NaN  (slide 6)
# =====================================================================
def step4():
    title("STEP 4 · between() is False for NaN, so missing values count as bad")
    df = pd.DataFrame({"price": [59.9, -1.0, None, 20000.0, 10.0]})
    lo, hi = 0.01, 10000## price must be between 0.01 and 10,000

    naive = (df["price"] < lo) | (df["price"] > hi)#pandas မှာ NaN နဲ့ နှိုင်းယှဉ်တာ အားလုံးက False ပါ
    safe = ~df["price"].between(lo, hi)
    print(df.assign(naive_bad=naive, safe_bad=safe), "\n")
    print(f"naive  (price < lo) | (price > hi) -> {int(naive.sum())} bad   <- the NaN slips through")
    print(f"safe   ~price.between(lo, hi)      -> {int(safe.sum())} bad   <- the NaN is caught")

#"NaN ကို < > နဲ့ နှိုင်းယှဉ်ရင် အမြဲ False ထွက်လို့ check ကနေ လွတ်သွားတယ်။ 
# ~between() က 'range ထဲ မရှိတာ အကုန် bad' လို့ စစ်လို့ NaN ကိုပါ ဖမ်းမိတယ်။"
# =====================================================================
# STEP 5 · schema check  (slide 7)
# =====================================================================
def step5():
    title("STEP 5 · check the schema first (fail fast)")
    try:
        items = pd.read_csv(ITEMS_FILE)
    except FileNotFoundError:
        # the file did not arrive: an upstream outage, so it is a DATA problem
        print(f"DataQualityError: freshness: file not found: {ITEMS_FILE.name}")
        return
    check_schema(items)

    for label, broken in [
        ("price renamed to item_price", items.rename(columns={"price": "item_price"})),
        ("price sent as text '59,90'",   items.assign(price=items["price"].astype(str).str.replace(".", ","))),
    ]:
        try:
            check_schema(broken)
        except DataQualityError as e:
            print(f"{label:<30} -> DataQualityError: {e}")


# =====================================================================
# STEP 6 · all checks on the real file  (slides 8–9)
# =====================================================================
def step6():
    title("STEP 6 · run every check on the REAL file")
    try:
        items = pd.read_csv(ITEMS_FILE)
        orders = pd.read_csv(ORDERS_FILE, usecols=["order_id"])
    except FileNotFoundError as e:
        # the file did not arrive: an upstream outage, so it is a DATA problem
        print(f"DataQualityError: freshness: file not found: {Path(e.filename).name}")
        return

    try:
        check_schema(items)                                   # gate: columns first
        results = run_all_checks(items, set(orders["order_id"]))
        show(results)
        decide(results)                                       # error -> raise
    except DataQualityError as e:
        print(f"\nSTOP -> DataQualityError: {e}")


# =====================================================================
# STEP 7 · break a copy, run all checks, then decide  (slides 8–9)
# =====================================================================
def step7():
    title("STEP 7 · break a COPY, run every check, then decide")
    try:
        items = pd.read_csv(ITEMS_FILE)
        orders = pd.read_csv(ORDERS_FILE, usecols=["order_id"])
    except FileNotFoundError as e:
        print(f"DataQualityError: freshness: file not found: {Path(e.filename).name}")
        return

    bad = pd.concat([items, items.head(50)], ignore_index=True)   # 50 rows delivered twice
    bad.loc[100:104, "price"] = None                              # 5 missing prices
    bad.loc[200:202, "freight_value"] = -1                        # 3 negative freights
    print("Broken copy: +50 duplicate rows, 5 NULL prices, 3 negative freights\n")

    try:
        check_schema(bad)
        results = run_all_checks(bad, set(orders["order_id"]))
        show(results)
        decide(results)
    except DataQualityError as e:
        print(f"\nSTOP -> DataQualityError: {e}")
        print("One run shows EVERY problem, not just the first one.")


STEPS = {"1": step1, "2": step2, "3": step3, "4": step4,
         "5": step5, "6": step6, "7": step7}

if __name__ == "__main__":
    chosen = sys.argv[1:] or list(STEPS)
    for s in chosen:
        STEPS[s]()
