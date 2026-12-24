"""
tests/test_etl_pipeline.py · unit tests for scripts/etl_pipeline.py
=====================================================================
The gates check the DATA on every run. These tests check the CODE of the gates,
before it goes to Airflow. No database needed: only pandas functions are tested.

Run from the project root:   pytest
"""
import ast
from collections import Counter
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

import etl_pipeline as etl

SCRIPT = Path(etl.__file__)


# ---------------------------------------------------------------------
# helpers: tiny DataFrames shaped like the raw CSV files
# ---------------------------------------------------------------------
def raw_orders(**changes):
    row = {
        "order_id": "o1", "customer_id": "c1", "order_status": "delivered",
        "order_purchase_timestamp": "2017-10-02 10:56:33",
        "order_approved_at": "2017-10-02 11:07:15",
        "order_delivered_carrier_date": "2017-10-04 19:55:00",
        "order_delivered_customer_date": "2017-10-10 21:25:13",
        "order_estimated_delivery_date": "2017-10-18 00:00:00",
    }
    row.update(changes)
    return pd.DataFrame([row])


def raw_items(rows):
    base = {"order_id": "o1", "order_item_id": 1, "product_id": "p1", "seller_id": "s1",
            "shipping_limit_date": "2017-10-06 11:07:15", "price": 29.99, "freight_value": 8.72}
    return pd.DataFrame([{**base, **r} for r in rows])


def dims():
    customers = pd.DataFrame({"customer_id": ["c1"], "customer_unique_id": ["u1"],
                              "customer_zip_code_prefix": [1234], "customer_city": ["sp"],
                              "customer_state": ["SP"]})
    products = pd.DataFrame({"product_id": ["p1"], "product_category_name": ["beleza_saude"],
                             "product_weight_g": [500.0], "product_length_cm": [20.0],
                             "product_height_cm": [10.0], "product_width_cm": [15.0],
                             "product_photos_qty": [1.0]})
    categories = pd.DataFrame({"product_category_name": ["beleza_saude"],
                               "product_category_name_english": ["health_beauty"]})
    sellers = pd.DataFrame({"seller_id": ["s1"], "seller_zip_code_prefix": [9350],
                            "seller_city": ["rio"], "seller_state": ["RJ"]})
    return (etl.transform_customers(customers),
            etl.transform_products(products, categories),
            etl.transform_sellers(sellers))


# =====================================================================
# the script itself
# =====================================================================
def test_no_function_defined_twice():
    """Two `def limit` in one file: Python keeps the LAST one, silently."""
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    names = Counter(n.name for n in tree.body if isinstance(n, ast.FunctionDef))
    twice = [name for name, count in names.items() if count > 1]
    assert twice == [], f"defined more than once: {twice}"


# =====================================================================
# Gate 2 · limit — > 1% of the batch AND > MIN_BAD_ROWS
# =====================================================================
@pytest.mark.parametrize("n_bad, n_total, passes", [
    (0, 0, True),            # nothing new
    (1, 50, True),           # small batch: one typo is fine
    (10, 50, True),
    (11, 50, False),
    (994, 99_441, True),     # full load: 1% = 994
    (995, 99_441, False),
])
def test_limit(n_bad, n_total, passes):
    if passes:
        etl.limit("GATE 2", "orders", n_bad, n_total)
    else:
        with pytest.raises(etl.DataQualityError):
            etl.limit("GATE 2", "orders", n_bad, n_total)


# =====================================================================
# TRANSFORM
# =====================================================================
def test_transform_orders_cleans_text_and_adds_columns():
    df = etl.transform_orders(raw_orders(order_id=" o1 ", order_status=" Delivered "))
    assert df.loc[0, "order_id"] == "o1"
    assert df.loc[0, "order_status"] == "delivered"
    assert df.loc[0, "purchase_ts"] == pd.Timestamp("2017-10-02 10:56:33")
    assert df.loc[0, "delivery_days"] == 8
    assert not df.loc[0, "is_late"]


def test_transform_orders_bad_date_becomes_nat():
    df = etl.transform_orders(raw_orders(order_purchase_timestamp="not a date"))
    assert pd.isna(df.loc[0, "purchase_ts"])          # Gate 2 quarantines it


def test_transform_orders_date_format_is_strict():
    """Differs from validate.py (no format=): a date without the time becomes NaT here."""
    df = etl.transform_orders(raw_orders(order_purchase_timestamp="2017-10-02"))
    assert pd.isna(df.loc[0, "purchase_ts"])


def test_transform_orders_not_delivered_is_late_unknown():
    df = etl.transform_orders(raw_orders(order_delivered_customer_date=None))
    assert pd.isna(df.loc[0, "is_late"])
    assert pd.isna(df.loc[0, "delivery_days"])


def test_transform_items_total_amount():
    df = etl.transform_items(raw_items([{"price": 10.0, "freight_value": 2.5}]))
    assert df.loc[0, "total_amount"] == 12.5


def test_transform_zip_code_keeps_leading_zero():
    customers, _, sellers = dims()
    assert customers.loc[0, "zip_code_prefix"] == "01234"
    assert sellers.loc[0, "zip_code_prefix"] == "09350"


def test_transform_products_category_and_sizes():
    _, products, _ = dims()
    row = products.iloc[0]
    assert row["category_en"] == "health_beauty"
    assert [row["weight_g"], row["length_cm"], row["height_cm"], row["width_cm"],
            row["photos_qty"]] == [500, 20, 10, 15, 1]


# =====================================================================
# INCREMENT
# =====================================================================
def test_new_rows_after_watermark_only():
    orders = etl.transform_orders(pd.concat([
        raw_orders(order_id="old", order_purchase_timestamp="2017-01-01 00:00:00"),
        raw_orders(order_id="new", order_purchase_timestamp="2017-06-01 00:00:00"),
    ], ignore_index=True))
    items = etl.transform_items(raw_items([{"order_id": "old"}, {"order_id": "new"},
                                           {"order_id": "not_in_file"}]))
    new_orders, new_items, orphans = etl.new_rows(orders, items, datetime(2017, 3, 1))
    assert list(new_orders["order_id"]) == ["new"]
    assert list(new_items["order_id"]) == ["new"]
    assert orphans == 1


def test_new_rows_first_run_takes_everything():
    orders = etl.transform_orders(raw_orders())
    items = etl.transform_items(raw_items([{}]))
    new_orders, new_items, _ = etl.new_rows(orders, items, None)
    assert len(new_orders) == 1 and len(new_items) == 1


# =====================================================================
# GATE 2 · apply_rules — one row can collect several reasons
# =====================================================================
def test_apply_rules_reasons_and_counts():
    df = pd.DataFrame({"price": [10.0, -1.0, None], "freight": [1.0, -5.0, 1.0]})
    is_bad, reason, results = etl.apply_rules(df, [
        ("bad_price", ~df["price"].between(0.01, 10_000)),
        ("bad_freight", df["freight"] < 0),
    ])
    assert list(is_bad) == [False, True, True]
    assert reason[1] == "bad_price;bad_freight;"
    assert reason[2] == "bad_price;"                   # NULL price is a bad price
    assert [(r.name, r.bad_rows) for r in results] == [("bad_price", 2), ("bad_freight", 1)]
    assert all(r.severity == "warn" for r in results)


def test_stop_on_errors_ignores_warnings():
    etl.stop_on_errors([etl.CheckResult("x", "warn", 5)], "G")         # no raise
    with pytest.raises(etl.DataQualityError, match="y=2"):
        etl.stop_on_errors([etl.CheckResult("y", "error", 2)], "G")


# =====================================================================
# fact table (pandas merge, no database)
# =====================================================================
def lookups():
    return {
        "customer": pd.DataFrame({"customer_id": ["c1"], "customer_key": [10]}),
        "product":  pd.DataFrame({"product_id": ["p1"], "product_key": [20]}),
        "seller":   pd.DataFrame({"seller_id": ["s1"], "seller_key": [30]}),
        "date":     pd.DataFrame({"full_date": pd.date_range("2017-10-01", "2017-10-31").date,
                                  "date_key": range(20171001, 20171032)}),
    }


def test_build_fact_keys():
    orders = etl.transform_orders(raw_orders())
    items = etl.transform_items(raw_items([{"order_item_id": 1}, {"order_item_id": 2}]))
    fact = etl.build_fact(orders, items, lookups())
    assert len(fact) == 2
    row = fact.iloc[0]
    assert (row.customer_key, row.product_key, row.seller_key) == (10, 20, 30)
    assert (row.purchase_date_key, row.delivered_date_key, row.estimated_date_key) == \
           (20171002, 20171010, 20171018)


def test_build_fact_unknown_keys_are_minus_one():
    orders = etl.transform_orders(raw_orders(customer_id="c_missing",
                                             order_delivered_customer_date=None))
    items = etl.transform_items(raw_items([{"product_id": "p_missing"}]))
    row = etl.build_fact(orders, items, lookups()).iloc[0]
    assert row.customer_key == -1 and row.product_key == -1
    assert row.delivered_date_key == -1                 # not delivered yet


# =====================================================================
# small helpers
# =====================================================================
def test_to_run_id_same_text_same_uuid():
    a = etl.to_run_id("manual__2026-12-14T03:48:24.977222+00:00")
    assert a == etl.to_run_id("manual__2026-12-14T03:48:24.977222+00:00")
    assert a != etl.to_run_id("manual__2026-12-15T00:00:00+00:00")
    uuid_text = "6f1c2a52-6a4e-4d0e-9a33-2f1d3c4b5a69"
    assert etl.to_run_id(uuid_text) == uuid_text


def test_to_rows_turns_missing_into_none():
    df = pd.DataFrame({"a": [1.5, None], "b": pd.array([1, None], dtype="Int64"),
                       "c": [pd.Timestamp("2017-01-01"), pd.NaT]})
    assert etl.to_rows(df)[1] == (None, None, None)
