"""
olist_check_raw.py · GATE 1 (raw) as Airflow tasks
===================================================
Checks every raw table after it has been loaded, before raw -> staging runs.

    per table:  not_empty        COUNT(*) > 0
                schema           all required columns exist
                numeric_<col>    raw text can be cast to a number (order_items only)

Every check is its own task, so a failure shows up in the Graph view as one
red box (for example check_raw.order_items.numeric_price) and nothing
downstream runs.

Edit RAW_TABLES if your raw table names are different.
"""
from airflow.sdk import dag, TaskGroup
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLTableCheckOperator,
)

CONN = "olist_dw"

# raw table -> columns it must have (same rules as REQUIRED in etl_pipeline.py)
RAW_TABLES = {
    "raw.orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "raw.order_items": [
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value",
    ],
    "raw.customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "raw.products": [
        "product_id", "product_category_name", "product_weight_g", "product_photos_qty",
    ],
    "raw.sellers": [
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
    ],
    "raw.category_translation": [
        "product_category_name", "product_category_name_english",
    ],
}

# columns that must hold numbers (raw tables usually store everything as TEXT)
NUMERIC = {
    "raw.order_items": ["order_item_id", "price", "freight_value"],
}

NUMBER_PATTERN = r"^-?[0-9]+(\.[0-9]+)?$"


def schema_check_sql(table: str, cols: list[str]) -> str:
    """Returns TRUE only when every required column exists."""
    schema, name = table.split(".")
    col_list = ", ".join(f"'{c}'" for c in cols)
    return f"""
        SELECT COUNT(*) = {len(cols)} AS all_columns_present
        FROM information_schema.columns
        WHERE table_schema = '{schema}'
          AND table_name   = '{name}'
          AND column_name IN ({col_list});
    """


@dag(schedule=None, tags=["olist", "dq", "gate1"])
def olist_check_raw():

    with TaskGroup("check_raw"):
        for table, cols in RAW_TABLES.items():
            short = table.split(".")[1]

            with TaskGroup(short):
                not_empty = SQLTableCheckOperator(
                    task_id="not_empty",
                    conn_id=CONN,
                    table=table,
                    checks={"not_empty": {"check_statement": "COUNT(*) > 0"}},
                )

                schema = SQLCheckOperator(
                    task_id="schema",
                    conn_id=CONN,
                    sql=schema_check_sql(table, cols),
                )

                # the numeric checks need the columns, so they run after the schema check
                for col in NUMERIC.get(table, []):
                    numeric = SQLTableCheckOperator(
                        task_id=f"numeric_{col}",
                        conn_id=CONN,
                        table=table,
                        checks={
                            f"{col}_is_numeric": {
                                "check_statement": (
                                    f"COUNT(*) FILTER (WHERE {col} IS NOT NULL "
                                    f"AND {col}::text !~ '{NUMBER_PATTERN}') = 0"
                                )
                            }
                        },
                    )
                    schema >> numeric


olist_check_raw()
