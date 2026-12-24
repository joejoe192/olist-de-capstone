
import os
import pandas as pd
import logging

from pathlib import Path
from dotenv import load_dotenv

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)
log = logging.getLogger(__name__)

# Project configuration
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

DATA_DIR = BASE_DIR / os.getenv("DATA_DIR")

# --------------------------------
# TEST 1: pd.to_numeric()
# --------------------------------

print("\n========== TEST 1: to_numeric ==========")

prices = pd.Series(["58.90", "abc", "13", "25.50", None])

converted_prices = pd.to_numeric(
    prices,
    errors="coerce"
)

print("Original:")
print(prices)

print("\nConverted:")
print(converted_prices)

print("\nData type:", converted_prices.dtype)


# --------------------------------
# TEST 2: astype(int) vs Int64
# --------------------------------

print("\n========== TEST 2: astype ==========")

numbers = pd.Series([1, None])

print("\nOriginal:")
print(numbers)

try:
    result = numbers.astype(int)
    print(result)
except (ValueError, TypeError) as e:
    print("Error:", e)

# Nullable integer
nullable_numbers = numbers.astype("Int64")

print("\nNullable Int64:")
print(nullable_numbers)

print("Data type:", nullable_numbers.dtype)


# --------------------------------
# TEST 3: category
# --------------------------------

print("\n========== TEST 3: category ==========")

orders_file = DATA_DIR / "olist_orders_dataset.csv"

df = pd.read_csv(orders_file)

print("\nOriginal order_status:")
print(df["order_status"].dtype)

before_memory = df["order_status"].memory_usage(deep=True)

df["order_status"] = df["order_status"].astype("category")

after_memory = df["order_status"].memory_usage(deep=True)

print("\nAfter conversion:")
print(df["order_status"].dtype)

print("Before memory:", before_memory, "bytes")
print("After memory:", after_memory, "bytes")

print("\nUnique statuses:")
print(df["order_status"].value_counts())

# Memory savings
print(
    f"\nMemory saved: "
    f"{before_memory - after_memory} bytes"
)


