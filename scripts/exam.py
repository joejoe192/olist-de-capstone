"""
Python live coding exam - Olist order_items                         (about 30 minutes)

Q1  Drop null values                       5 min
Q2  Find and remove duplicates             5 min
Q3  Find suspicious items (for + if/else)  5 min
Q4  Build the rejected rows                5 min
Q5  Create two tables and load             8 min

Fill in every TODO, including the calls after each function and main().
The DB connection and the data are given. Read the question sheet for each step.
Run from the project root:  python scripts/exam.py
"""
import os
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------- DB connection (from .env) - given ----------
BASE_DIR = Path(__file__).resolve().parent.parent   # scripts/ -> project root
load_dotenv(BASE_DIR / ".env")

DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_URL = (f"postgresql+psycopg2://{DB_USER}:{quote_plus(DB_PASSWORD or '')}"
          f"@{DB_HOST}:{DB_PORT}/{DB_NAME}")

engine = create_engine(DB_URL)

# ---------- Raw data - given ----------
items = pd.DataFrame({
    "order_id":      ["o1", "o1", "o2", "o3", "o4", "o5", "o5", "o6", "o7", "o8"],
    "order_item_id": [1,    2,    1,    1,    1,    1,    1,    1,    1,    1],
    "seller_id":     ["s1", "s1", "s2", "s2", "s2", "s3", "s3", None, "s3", "s1"],
    "price":         [12.34, 12.34, 1000.00, 25.00, 40.00, 59.94, 59.94, 80.00, None, 7.77],
    "freight_value": [5.00,  5.00,  20.00,   30.00, 40.00, 15.10, 15.10, 10.00, 12.00, 8.00],
})


# =====================================================================
# Q1. Drop null values (5 min)
# =====================================================================
def drop_nulls(df):
    clean = df.dropna(subset=["seller_id", "price"])
    print(clean)
    dropped = len(df) - len(clean)
    return clean, dropped


clean_df, dropped = drop_nulls(items)
print("Rows dropped:", dropped)


# # =====================================================================
# # Q2. Find and remove duplicates (5 min)
# # An item is identified by order_id + order_item_id TOGETHER.
# # =====================================================================
# def handle_duplicates(df):
#     key = ["order_id", "order_item_id"]
#     dups = df[df.duplicated(subset=key, keep=False)]
#     print("Duplicate rows:")
#     print(dups)
#     clean = df.drop_duplicates(subset=key, keep="first")
#     print(clean)
#     removed = len(df) - len(clean)
#     return clean, removed


# deduped, removed = handle_duplicates(clean_df)
# print("Rows removed:", removed)


# # =====================================================================
# # Q3. Find suspicious items with a FOR loop and IF / ELIF / ELSE (5 min)
# # Strict comparisons (>): a value exactly equal is NOT suspicious.
# # =====================================================================
# def count_suspicious(df):
#     count = 0
#     for _, row in df.iterrows():
#         label = f"{row['order_id']} item {row['order_item_id']}"
#         if row["freight_value"] > row["price"]:
#             print(f"{label}: SUSPICIOUS - freight is higher than price")
#             count += 1
#         elif row["price"] > 1000:
#             print(f"{label}: SUSPICIOUS - price is over 1000")
#             count += 1
#         else:
#             print(f"{label}: ok")
#     return count


# suspicious = count_suspicious(deduped)
# print("Suspicious items:", suspicious)


# # =====================================================================
# # Q4. Build the rejected rows (5 min)
# # =====================================================================
# def build_rejected(raw_df, no_null_df):
#     key = ["order_id", "order_item_id"]
#     no_seller = raw_df[raw_df["seller_id"].isna()].copy()
#     no_seller["reject_reason"] = "missing seller_id"

#     no_price = raw_df[raw_df["seller_id"].notna() & raw_df["price"].isna()].copy()
#     no_price["reject_reason"] = "missing price"

#     dup = no_null_df[no_null_df.duplicated(subset=key, keep="first")].copy()
#     dup["reject_reason"] = "duplicate"

#     rejected = pd.concat([no_seller, no_price, dup], ignore_index=True)
#     print(rejected)
#     return rejected


# rejected_df = build_rejected(items, clean_df)
# print("Rejected:", len(rejected_df), "Good:", len(deduped), "Total:", len(rejected_df) + len(deduped))


# # =====================================================================
# # Q5. Create two tables and load (8 min)
# # The staging schema exists; these two tables do NOT exist yet.
# #
# # staging.order_items_clean
# #   order_id TEXT not null, order_item_id INTEGER not null, seller_id TEXT not null,
# #   price NUMERIC(10,2) not null, freight_value NUMERIC(10,2),
# #   loaded_at TIMESTAMP not null default now(),  PRIMARY KEY (order_id, order_item_id)
# #
# # staging.order_items_rejected
# #   order_id TEXT, order_item_id INTEGER, seller_id TEXT, price NUMERIC(10,2),
# #   freight_value NUMERIC(10,2), reject_reason TEXT not null,
# #   loaded_at TIMESTAMP not null default now()   (no primary key)
# # =====================================================================
# def load_items(good_df, rejected_df, engine):
#     create_sql = """
#     CREATE TABLE IF NOT EXISTS staging.order_items_clean (
#         order_id      TEXT          NOT NULL,
#         order_item_id INTEGER       NOT NULL,
#         seller_id     TEXT          NOT NULL,
#         price         NUMERIC(10,2) NOT NULL,
#         freight_value NUMERIC(10,2),
#         loaded_at     TIMESTAMP     NOT NULL DEFAULT now(),
#         PRIMARY KEY (order_id, order_item_id)
#     );
#     CREATE TABLE IF NOT EXISTS staging.order_items_rejected (
#         order_id      TEXT,
#         order_item_id INTEGER,
#         seller_id     TEXT,
#         price         NUMERIC(10,2),
#         freight_value NUMERIC(10,2),
#         reject_reason TEXT          NOT NULL,
#         loaded_at     TIMESTAMP     NOT NULL DEFAULT now()
#     );
#     """
#     with engine.begin() as conn:
#         conn.execute(text(create_sql))
#         conn.execute(text("DELETE FROM staging.order_items_clean"))
#         conn.execute(text("DELETE FROM staging.order_items_rejected"))
#         good_df.to_sql("order_items_clean", conn, schema="staging", if_exists="append", index=False)
#         rejected_df.to_sql("order_items_rejected", conn, schema="staging", if_exists="append", index=False)
#         good = conn.execute(text("SELECT COUNT(*) FROM staging.order_items_clean")).scalar()
#         bad = conn.execute(text("SELECT COUNT(*) FROM staging.order_items_rejected")).scalar()
#     print(f"Loaded {good} good items and {bad} rejected items")
#     return good, bad


# def main():
#     load_items(deduped, rejected_df, engine)


# if __name__ == "__main__":
#     main()
