"""
simple_etl_dag.py  -  olist_dw: raw -> staging -> dw (star schema)

                 dim_customer   dim_product
                          \\     /
                     fact_order_items      (one row per item in an order)
                          /     \\
                  dim_seller   dim_date    (purchase / delivered / estimated)

check_tables >> extract >> transform >> [ 4 dims ] >> load_fact >> check_load
"""
from contextlib import closing
from datetime import datetime, timedelta

import pandas as pd
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "olist_dw"  # Airflow UI > Admin > Connections

# False = only add new dimension rows, leave the existing ones exactly as they are
# True  = also overwrite existing rows with the values from raw (SCD type 1)
UPDATE_DIMS = False

# dw stores "no date yet" (e.g. not delivered) as this key, not as NULL
UNKNOWN_DATE_KEY = -1

RAW_COLS = {
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "products": [
        "product_id", "product_category_name", "product_weight_g", "product_photos_qty",
    ],
    "category_translation": ["product_category_name", "product_category_name_english"],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value",
    ],
}

# id = business key, cols = staging column -> type (same column names as in dw)
DIMS = {
    "customer": {
        "id": "customer_id",
        "cols": {
            "customer_id": "TEXT", "customer_unique_id": "TEXT",
            "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "product": {
        "id": "product_id",
        "cols": {
            "product_id": "TEXT", "category_pt": "TEXT", "category_en": "TEXT",
            "weight_g": "INT", "photos_qty": "INT",
        },
    },
    "seller": {
        "id": "seller_id",
        "cols": {
            "seller_id": "TEXT", "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "date": {  # date_key is calculated here: 2018-01-31 -> 20180131
        "id": "date_key",
        "cols": {
            "date_key": "INT", "full_date": "DATE", "year": "INT", "quarter": "INT",
            "month": "INT", "month_name": "TEXT", "day_name": "TEXT", "is_weekend": "BOOLEAN",
        },
    },
}

FACT_ID = ["order_id", "order_item_id"]
FACT_COLS = [
    "order_id", "order_item_id", "customer_key", "product_key", "seller_key",
    "purchase_date_key", "delivered_date_key", "estimated_date_key",
    "order_status", "price", "freight_value",
]


# ---------- helpers ----------
def read_df(sql, params=None):
    with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def insert_rows(cur, insert_sql, rows, batch=1000):
    """Insert many rows per statement. Works with both psycopg2 and psycopg 3."""
    for start in range(0, len(rows), batch):
        part = rows[start:start + batch]
        one_row = "(" + ", ".join(["%s"] * len(part[0])) + ")"
        sql = insert_sql.replace("VALUES %s", "VALUES " + ", ".join([one_row] * len(part)))
        cur.execute(sql, [value for row in part for value in row])


def write_df(df, insert_sql, before_sql=None):
    """before_sql + insert run in ONE transaction (an error rolls back both)."""
    df = df.astype(object).where(df.notna(), None)  # NaN / NaT -> NULL
    rows = list(df.itertuples(index=False, name=None))
    with closing(PostgresHook(CONN_ID).get_conn()) as conn:
        with conn, conn.cursor() as cur:
            if before_sql:
                cur.execute(before_sql)
            insert_rows(cur, insert_sql, rows)
    return len(rows)


def write_staging(df, name, col_types):
    """Rebuild staging.airflow_<name>. These tables belong to this DAG only."""
    table = f"staging.airflow_{name}"
    ddl = ", ".join(f"{col} {typ}" for col, typ in col_types.items())
    return write_df(
        df[list(col_types)],
        f"INSERT INTO {table} ({', '.join(col_types)}) VALUES %s",
        before_sql=f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({ddl});",
    )


def upsert_dw(df, table, cols, id_cols):
    """Insert new rows, update existing ones. A NULL never replaces an existing value."""
    updates = ", ".join(
        f"{c} = COALESCE(EXCLUDED.{c}, t.{c})" for c in cols if c not in id_cols
    )
    return write_df(
        df[cols],
        f"INSERT INTO {table} AS t ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({', '.join(id_cols)}) DO UPDATE SET {updates}",
    )


def to_date_key(dates):
    """2018-01-31 -> 20180131, missing date -> NULL."""
    return pd.to_numeric(dates.dt.strftime("%Y%m%d")).astype("Int64")


# ---------- DAG ----------
@dag(
    dag_id="simple_etl",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["olist", "etl", "star-schema"],
)
def simple_etl():

    @task(retries=0)
    def check_tables():
        """Check raw, staging and dw before touching any data."""
        problems = []

        if read_df("SELECT 1 FROM pg_namespace WHERE nspname = 'staging'").empty:
            problems.append("schema staging not found")

        # 1) tables and columns
        needed = {f"raw.{name}": cols for name, cols in RAW_COLS.items()}
        for name, dim in DIMS.items():
            needed[f"dw.dim_{name}"] = list(dict.fromkeys([f"{name}_key", *dim["cols"]]))
        needed["dw.fact_order_items"] = FACT_COLS

        for table, cols in needed.items():
            schema, name = table.split(".")
            found = read_df(
                """SELECT column_name, (column_default IS NOT NULL OR is_identity = 'YES') AS auto
                   FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s""",
                (schema, name),
            )
            names = found["column_name"].tolist()
            missing = [c for c in cols if c not in names]
            if not names:
                print(f"MISSING  {table}")
                problems.append(f"{table}: table not found")
            elif missing:
                print(f"BAD      {table}: missing {missing}")
                problems.append(f"{table}: missing {missing}, table has {names}")
            else:
                rows = read_df(f"SELECT count(*) AS n FROM {table}")["n"].iloc[0]
                print(f"OK       {table}: {rows} rows")

            # 2) the database must generate customer_key, product_key, seller_key
            key = name.replace("dim_", "") + "_key"
            if name.startswith("dim_") and name != "dim_date" and key in names:
                if not found.set_index("column_name").loc[key, "auto"]:
                    problems.append(f"{table}: {key} is not SERIAL / IDENTITY")

        # 3) one row per business key: needs a PRIMARY KEY / UNIQUE
        keys = [(f"dw.dim_{n}", [d["id"]]) for n, d in DIMS.items()]
        keys.append(("dw.fact_order_items", FACT_ID))
        for table, cols in keys:
            indexes = read_df(
                """SELECT string_agg(a.attname, ',' ORDER BY a.attname) AS cols
                   FROM pg_index i
                   JOIN pg_attribute a
                     ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                   WHERE i.indrelid = to_regclass(%s)
                     AND i.indisunique AND i.indpred IS NULL
                   GROUP BY i.indexrelid""",
                (table,),
            )["cols"].tolist()
            if ",".join(sorted(cols)) not in indexes:
                problems.append(f"{table}: no PRIMARY KEY / UNIQUE on {cols}")

        if problems:
            raise ValueError("Table check failed -> " + " | ".join(problems))

    @task
    def extract():
        """raw -> staging: copy as-is, everything as TEXT."""
        counts = {}
        for name, cols in RAW_COLS.items():
            df = read_df(f"SELECT {', '.join(c + '::text' for c in cols)} FROM raw.{name}")
            if df.empty:
                raise ValueError(f"raw.{name} is empty")
            counts[name] = write_staging(df, f"{name}_raw", {c: "TEXT" for c in cols})
        return counts

    @task
    def transform():
        """staging -> staging: clean, and shape into 4 dims + 1 fact."""
        raw = {}
        for name in RAW_COLS:
            df = read_df(f"SELECT * FROM staging.airflow_{name}_raw")
            for col in df.columns:
                df[col] = df[col].str.strip()
            raw[name] = df.mask(df == "")  # empty text -> NULL
        dims, counts = {}, {}

        # --- dim_customer, dim_seller: shorter column names, same as in dw
        for name in ["customer", "seller"]:
            df = raw[f"{name}s"].rename(columns={
                f"{name}_zip_code_prefix": "zip_code_prefix",
                f"{name}_city": "city",
                f"{name}_state": "state",
            })
            df["state"] = df["state"].str.upper()
            dims[name] = df

        # --- dim_product: add the English category name
        names = raw["category_translation"].dropna().drop_duplicates("product_category_name")
        df = raw["products"].merge(names, on="product_category_name", how="left")
        df = df.rename(columns={
            "product_category_name": "category_pt",
            "product_category_name_english": "category_en",
            "product_weight_g": "weight_g",
            "product_photos_qty": "photos_qty",
        })
        df["category_pt"] = df["category_pt"].fillna("unknown")
        df["category_en"] = df["category_en"].fillna(df["category_pt"])  # no translation
        for col in ["weight_g", "photos_qty"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        dims["product"] = df

        # --- fact: order_items JOIN orders (one row per item)
        orders = raw["orders"]
        orders["order_status"] = orders["order_status"].str.lower()
        for new, old in [
            ("purchase_date", "order_purchase_timestamp"),
            ("delivered_date", "order_delivered_customer_date"),
            ("estimated_date", "order_estimated_delivery_date"),
        ]:
            orders[new] = pd.to_datetime(orders[old], errors="coerce").dt.normalize()
            orders[f"{new}_key"] = to_date_key(orders[new])
        orders = orders.dropna(subset=["order_id", "customer_id", "purchase_date"])
        orders = orders.drop_duplicates(subset="order_id", keep="last")

        items = raw["order_items"]
        for col in ["order_item_id", "price", "freight_value"]:
            items[col] = pd.to_numeric(items[col], errors="coerce")
        items = items.dropna(subset=["order_id", "order_item_id", "product_id", "seller_id"])
        items = items.drop_duplicates(subset=FACT_ID, keep="last")

        fact = items.merge(orders, on="order_id", how="inner", validate="many_to_one")
        print(f"items without a valid order (dropped): {len(items) - len(fact)}")
        if fact.empty:
            raise ValueError("no order items left after transform")
        counts["fact"] = write_staging(fact, "fact_order_items", {
            "order_id": "TEXT", "order_item_id": "INT",
            "customer_id": "TEXT", "product_id": "TEXT", "seller_id": "TEXT",
            "purchase_date_key": "INT", "delivered_date_key": "INT", "estimated_date_key": "INT",
            "order_status": "TEXT", "price": "NUMERIC(12,2)", "freight_value": "NUMERIC(12,2)",
        })

        # --- dim_date: every day between the first and the last date in the fact
        used = fact[["purchase_date", "delivered_date", "estimated_date"]]
        day = pd.Series(pd.date_range(used.min().min(), used.max().max()))
        dims["date"] = pd.DataFrame({
            "date_key": to_date_key(day),
            "full_date": day.dt.date,
            "year": day.dt.year,
            "quarter": day.dt.quarter,
            "month": day.dt.month,
            "month_name": day.dt.month_name(),
            "day_name": day.dt.day_name(),
            "is_weekend": day.dt.dayofweek >= 5,
        })

        for name, df in dims.items():
            id_col = DIMS[name]["id"]
            df = df.dropna(subset=[id_col]).drop_duplicates(subset=id_col, keep="last")
            counts[name] = write_staging(df, f"dim_{name}", DIMS[name]["cols"])
        return counts

    @task
    def load_dim(name):
        """staging -> dw dimension. The database creates the surrogate key."""
        table, id_col = f"dw.dim_{name}", DIMS[name]["id"]
        df = read_df(f"SELECT * FROM staging.airflow_dim_{name}")
        if not UPDATE_DIMS:
            existing = read_df(f"SELECT {id_col} FROM {table}")[id_col]
            df = df[~df[id_col].isin(existing)]
        return upsert_dw(df, table, list(DIMS[name]["cols"]), [id_col])

    @task
    def load_fact():
        """Swap business ids for surrogate keys, then load the fact."""
        df = read_df("SELECT * FROM staging.airflow_fact_order_items")
        for col in ["purchase_date_key", "delivered_date_key", "estimated_date_key"]:
            df[col] = df[col].astype("Int64").fillna(UNKNOWN_DATE_KEY)

        for name in ["customer", "product", "seller"]:
            id_col, key_col = f"{name}_id", f"{name}_key"
            lookup = read_df(f"SELECT {key_col}, {id_col} FROM dw.dim_{name}")
            df = df.merge(lookup, on=id_col, how="left", validate="many_to_one")
            missing = int(df[key_col].isna().sum())
            if missing:
                raise ValueError(f"{missing} fact rows have no match in dw.dim_{name}")

        return upsert_dw(df, "dw.fact_order_items", FACT_COLS, FACT_ID)

    @task(retries=0)
    def check_load():
        """Every staging row is in the fact, and joining the dims gives the same total."""
        stg = read_df(
            """SELECT count(*) AS n, sum(price)::numeric(18,2) AS price
               FROM staging.airflow_fact_order_items"""
        ).iloc[0].to_dict()
        dw = read_df(
            """SELECT count(*) AS n, sum(f.price)::numeric(18,2) AS price
               FROM staging.airflow_fact_order_items s
               JOIN dw.fact_order_items f
                 ON f.order_id = s.order_id AND f.order_item_id = s.order_item_id
               JOIN dw.dim_customer c ON c.customer_key = f.customer_key
               JOIN dw.dim_product  p ON p.product_key  = f.product_key
               JOIN dw.dim_seller   l ON l.seller_key   = f.seller_key
               JOIN dw.dim_date     d ON d.date_key     = f.purchase_date_key"""
        ).iloc[0].to_dict()
        print(f"staging: {stg}   dw star join: {dw}")
        if stg != dw:
            raise ValueError(f"staging and dw do not match: {stg} vs {dw}")

    dims = [load_dim.override(task_id=f"load_dim_{name}")(name) for name in DIMS]
    check_tables() >> extract() >> transform() >> dims >> load_fact() >> check_load()


simple_etl()