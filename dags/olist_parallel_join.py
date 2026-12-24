"""
olist_parallel_join.py · Week 11 slide 9, example 2: parallel, then join
=========================================================================
raw -> staging -> dw for orders + order_items, in SQL, built on olist_check_raw.py.

    load_orders ─┐
                 ├─► dq_staging ─► load_dw
    load_items  ─┘

  load_orders  (group)   check raw.orders        -> raw.orders        into staging.orders_parallel
  load_items   (group)   check raw.order_items   -> raw.order_items   into staging.order_items_parallel
                         the two groups share nothing, so they run AT THE SAME TIME
  dq_staging   (group)   JOIN: waits for BOTH loads. "every item has an order" needs both tables,
                         so it can only run here. Its checks run in parallel too.
  load_dw                staging -> dw.fact_order_items_parallel (dims looked up, -1 = Unknown)

Lab tables only (*_parallel): the capstone's staging.orders / order_items and
dw.fact_order_items are never touched. Every run reloads the lab tables in full
(TRUNCATE + INSERT): no watermark here, this DAG is about the shape of a DAG.

Open a run -> Gantt: the load_orders and load_items bars overlap (parallel),
dq_staging starts only after the later of the two ends (join).
"""
from airflow.sdk import dag, TaskGroup
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLExecuteQueryOperator,
    SQLTableCheckOperator,
)

CONN = "olist_dw"                        # same connection as olist_check_raw.py
PRICE_RANGE = (0.01, 10_000)             # same rule as etl_pipeline.py

# raw table -> columns it must have (same rules as olist_check_raw.py)
RAW_COLUMNS = {
    "raw.orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "raw.order_items": [
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value",
    ],
}


def schema_check_sql(table: str, cols: list[str]) -> str:
    """Returns TRUE only when every required column exists (from olist_check_raw.py)."""
    schema, name = table.split(".")
    col_list = ", ".join(f"'{c}'" for c in cols)
    return f"""
        SELECT COUNT(*) = {len(cols)} AS all_columns_present
        FROM information_schema.columns
        WHERE table_schema = '{schema}'
          AND table_name   = '{name}'
          AND column_name IN ({col_list});
    """


def ts(col: str) -> str:
    """raw text -> TIMESTAMP, empty text -> NULL (works for TEXT and TIMESTAMP raw columns)."""
    return f"NULLIF(TRIM({col}::text), '')::timestamp"


# ---------------------------------------------------------------------
# LOAD SQL · raw -> staging lab tables (rename, trim, lower, cast)
# ---------------------------------------------------------------------
LOAD_ORDERS_SQL = [
    """
    CREATE TABLE IF NOT EXISTS staging.orders_parallel (
        order_id              TEXT,
        customer_id           TEXT,
        order_status          TEXT,
        purchase_ts           TIMESTAMP,
        approved_ts           TIMESTAMP,
        delivered_carrier_ts  TIMESTAMP,
        delivered_customer_ts TIMESTAMP,
        estimated_delivery_ts TIMESTAMP,
        loaded_at             TIMESTAMP DEFAULT now()
    )
    """,
    "TRUNCATE staging.orders_parallel",
    f"""
    INSERT INTO staging.orders_parallel
        (order_id, customer_id, order_status, purchase_ts, approved_ts,
         delivered_carrier_ts, delivered_customer_ts, estimated_delivery_ts)
    SELECT TRIM(order_id::text),
           TRIM(customer_id::text),
           LOWER(TRIM(order_status::text)),
           {ts("order_purchase_timestamp")},
           {ts("order_approved_at")},
           {ts("order_delivered_carrier_date")},
           {ts("order_delivered_customer_date")},
           {ts("order_estimated_delivery_date")}
    FROM raw.orders
    """,
]

LOAD_ITEMS_SQL = [
    """
    CREATE TABLE IF NOT EXISTS staging.order_items_parallel (
        order_id          TEXT,
        order_item_id     INTEGER,
        product_id        TEXT,
        seller_id         TEXT,
        shipping_limit_ts TIMESTAMP,
        price             NUMERIC(10,2),
        freight_value     NUMERIC(10,2),
        loaded_at         TIMESTAMP DEFAULT now()
    )
    """,
    "TRUNCATE staging.order_items_parallel",
    f"""
    INSERT INTO staging.order_items_parallel
        (order_id, order_item_id, product_id, seller_id, shipping_limit_ts, price, freight_value)
    SELECT TRIM(order_id::text),
           TRIM(order_item_id::text)::integer,
           TRIM(product_id::text),
           TRIM(seller_id::text),
           {ts("shipping_limit_date")},
           TRIM(price::text)::numeric,
           TRIM(freight_value::text)::numeric
    FROM raw.order_items
    """,
]

# ---------------------------------------------------------------------
# LOAD SQL · staging -> dw lab fact (same columns as dw.fact_order_items)
# ---------------------------------------------------------------------
LOAD_DW_SQL = [
    "CREATE TABLE IF NOT EXISTS dw.fact_order_items_parallel "
    "(LIKE dw.fact_order_items INCLUDING DEFAULTS)",
    "TRUNCATE dw.fact_order_items_parallel",
    """
    INSERT INTO dw.fact_order_items_parallel
        (order_id, order_item_id, customer_key, product_key, seller_key,
         purchase_date_key, delivered_date_key, estimated_date_key,
         order_status, price, freight_value)
    SELECT i.order_id,
           i.order_item_id,
           COALESCE(c.customer_key, -1),          -- lookup failed -> Unknown
           COALESCE(p.product_key,  -1),
           COALESCE(s.seller_key,   -1),
           COALESCE(dp.date_key, -1),
           COALESCE(dd.date_key, -1),             -- -1 = not delivered yet
           COALESCE(de.date_key, -1),
           o.order_status,
           i.price,
           i.freight_value
    FROM staging.order_items_parallel i
    JOIN staging.orders_parallel      o  ON o.order_id    = i.order_id
    LEFT JOIN dw.dim_customer         c  ON c.customer_id = o.customer_id
    LEFT JOIN dw.dim_product          p  ON p.product_id  = i.product_id
    LEFT JOIN dw.dim_seller           s  ON s.seller_id   = i.seller_id
    LEFT JOIN dw.dim_date             dp ON dp.full_date  = o.purchase_ts::date
    LEFT JOIN dw.dim_date             dd ON dd.full_date  = o.delivered_customer_ts::date
    LEFT JOIN dw.dim_date             de ON de.full_date  = o.estimated_delivery_ts::date
    """,
]


@dag(schedule=None, catchup=False, max_active_runs=1, tags=["olist", "demo", "parallel"])
def olist_parallel_join():

    # ---- 1. PARALLEL: two branches that share nothing ------------------------
    with TaskGroup("load_orders") as load_orders:
        not_empty = SQLTableCheckOperator(
            task_id="check_not_empty", conn_id=CONN, table="raw.orders",
            checks={"not_empty": {"check_statement": "COUNT(*) > 0"}},
        )
        schema = SQLCheckOperator(
            task_id="check_schema", conn_id=CONN,
            sql=schema_check_sql("raw.orders", RAW_COLUMNS["raw.orders"]),
        )
        load = SQLExecuteQueryOperator(
            task_id="to_staging", conn_id=CONN, sql=LOAD_ORDERS_SQL,
        )
        [not_empty, schema] >> load                    # load only a usable raw table

    with TaskGroup("load_items") as load_items:
        not_empty = SQLTableCheckOperator(
            task_id="check_not_empty", conn_id=CONN, table="raw.order_items",
            checks={"not_empty": {"check_statement": "COUNT(*) > 0"}},
        )
        schema = SQLCheckOperator(
            task_id="check_schema", conn_id=CONN,
            sql=schema_check_sql("raw.order_items", RAW_COLUMNS["raw.order_items"]),
        )
        load = SQLExecuteQueryOperator(
            task_id="to_staging", conn_id=CONN, sql=LOAD_ITEMS_SQL,
        )
        [not_empty, schema] >> load

    # ---- 2. JOIN: checks that need what BOTH branches loaded ------------------
    with TaskGroup("dq_staging") as dq_staging:
        SQLCheckOperator(
            task_id="orders_unique",
            conn_id=CONN,
            sql="SELECT COUNT(*) = COUNT(DISTINCT order_id) FROM staging.orders_parallel",
        )
        SQLCheckOperator(
            task_id="items_unique",
            conn_id=CONN,
            sql="""SELECT COUNT(*) = COUNT(DISTINCT (order_id, order_item_id))
                   FROM staging.order_items_parallel""",
        )
        SQLCheckOperator(                               # the reason for the join:
            task_id="every_item_has_an_order",          # needs BOTH staging tables
            conn_id=CONN,
            sql="""SELECT COUNT(*) = 0
                   FROM staging.order_items_parallel i
                   LEFT JOIN staging.orders_parallel o ON o.order_id = i.order_id
                   WHERE o.order_id IS NULL""",
        )
        SQLTableCheckOperator(
            task_id="price_in_range",
            conn_id=CONN,
            table="staging.order_items_parallel",
            checks={"price_in_range": {"check_statement":
                f"COUNT(*) FILTER (WHERE price NOT BETWEEN {PRICE_RANGE[0]} AND {PRICE_RANGE[1]}) = 0"}},
        )

    # ---- 3. after the join ----------------------------------------------------
    load_dw = SQLExecuteQueryOperator(task_id="load_dw", conn_id=CONN, sql=LOAD_DW_SQL)

    [load_orders, load_items] >> dq_staging >> load_dw


olist_parallel_join()
