"""
make_bad_files.py · Week 10 Day 2 (slide 18)
Write corrupted copies of the Olist files, one problem per file,
to test that each gate blocks what it should. The original files are only read.

Run:
    python scripts/make_bad_files.py

Expected result when you feed each file to validate.py:
  empty.csv              -> GATE 1 · raw:     not_empty
  renamed_column.csv     -> GATE 1 · raw:     schema (missing price)
  duplicates.csv         -> GATE 2 · staging: unique key -> stop
  five_bad_prices.csv    -> GATE 2 · staging: 5 quarantined, SUCCESS
  cents.csv              -> GATE 2 · staging: bad rows over 1% -> stop
  unknown_orders.csv     -> GATE 3 · dw:      items without an order -> rollback
  bad_status_orders.csv  -> GATE 2 · staging: 3 orders + their items quarantined (cascade), SUCCESS
"""
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
ITEMS_FILE = DATA_DIR / "olist_order_items_dataset.csv"
ORDERS_FILE = DATA_DIR / "olist_orders_dataset.csv"
OUT = BASE_DIR / "data" / "corrupted"


def make_bad_files():
    OUT.mkdir(parents=True, exist_ok=True)

    # ---- order_items ------------------------------------------------
    src = pd.read_csv(ITEMS_FILE)

    # GATE 1 · raw
    src.head(0).to_csv(OUT / "empty.csv", index=False)                       # header only, 0 rows
    src.rename(columns={"price": "item_price"}).to_csv(
        OUT / "renamed_column.csv", index=False)                             # schema drift

    # GATE 2 · staging
    pd.concat([src, src.head(50)]).to_csv(OUT / "duplicates.csv", index=False)   # 50 rows twice

    few = src.copy()
    few.loc[few.index[:5], "price"] = -10                                    # 5 bad rows
    few.to_csv(OUT / "five_bad_prices.csv", index=False)

    src.assign(price=src["price"] * 100).to_csv(OUT / "cents.csv", index=False)  # unit mismatch

    # GATE 3 · dw
    unknown = src.copy()
    unknown.loc[unknown.index[:3], "order_id"] = "ffffffffffffffffffffffffffffffff"   # no such order
    unknown.loc[unknown.index[:3], "order_item_id"] = [1, 2, 3]
    unknown.to_csv(OUT / "unknown_orders.csv", index=False)

    # ---- orders (cascade demo) --------------------------------------
    orders = pd.read_csv(ORDERS_FILE)
    orders.loc[orders.index[:3], "order_status"] = "lost"                   # unknown status
    orders.to_csv(OUT / "bad_status_orders.csv", index=False)

    print(f"Corrupted copies written to {OUT}:")
    for f in sorted(OUT.glob("*.csv")):
        print(f"  {f.name}")


if __name__ == "__main__":
    make_bad_files()
