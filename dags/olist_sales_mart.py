"""
olist_sales_mart.py · Week 11 · a DAG that starts when the fact table changes
==============================================================================
No time schedule. This DAG runs every time olist_etl's gate3_dw succeeds:

    olist_etl:          gate1_raw -> gate2_staging -> gate3_dw --(Asset event)--+
                                                                                 |
    olist_sales_mart:   refresh_mart -> check_mart -> export_kpi_csv -> email_report

  refresh_mart     rebuild mart.daily_sales and mart.category_sales from the star schema
                   (TRUNCATE + INSERT in one transaction: always the full, current picture)
  check_mart       SUM(revenue) in the mart = SUM(price) in the fact (nothing lost)
  export_kpi_csv   data/output/kpi_daily_sales.csv, for Excel / Power BI
  email_report     the headline numbers by email (smtp_default, e.g. Mailpit)

The link is the Asset below. It must be the same name and uri as in olist_etl.py.
gate3_dw declares it in outlets=[...]; this DAG has schedule=[...].
See it in the UI: Assets page, and the Dags list shows "Asset" as the schedule.

Needs: connections olist_dw and smtp_default, the project mounted at /opt/airflow/project.
"""
from pathlib import Path

from airflow.sdk import DAG, Asset, task
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLExecuteQueryOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.operators.smtp import EmailOperator

CONN = "olist_dw"
EMAIL_TO = "team@example.com"
EMAIL_FROM = "airflow@example.com"
OUTPUT = Path("/opt/airflow/project/data/output/kpi_daily_sales.csv")

# same Asset as in olist_etl.py (name + uri must match exactly)
FACT_ORDER_ITEMS = Asset(name="olist_fact_order_items", uri="file://olist/dw/fact_order_items")

# orders that never turned into a sale do not count as revenue
NOT_SOLD = "('canceled', 'unavailable')"

REFRESH_SQL = [
    "CREATE SCHEMA IF NOT EXISTS mart",
    """
    CREATE TABLE IF NOT EXISTS mart.daily_sales (
        sales_date       DATE PRIMARY KEY,
        orders           INTEGER,
        items            INTEGER,
        revenue          NUMERIC(14,2),
        freight          NUMERIC(14,2),
        avg_order_value  NUMERIC(14,2),
        refreshed_at     TIMESTAMP DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS mart.category_sales (
        category      TEXT PRIMARY KEY,
        orders        INTEGER,
        items         INTEGER,
        revenue       NUMERIC(14,2),
        refreshed_at  TIMESTAMP DEFAULT now()
    )
    """,
    "TRUNCATE mart.daily_sales, mart.category_sales",
    f"""
    INSERT INTO mart.daily_sales (sales_date, orders, items, revenue, freight, avg_order_value)
    SELECT d.full_date,
           COUNT(DISTINCT f.order_id),
           COUNT(*),
           SUM(f.price),
           SUM(f.freight_value),
           ROUND(SUM(f.price) / NULLIF(COUNT(DISTINCT f.order_id), 0), 2)
    FROM dw.fact_order_items f
    JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
    WHERE f.order_status NOT IN {NOT_SOLD}
    GROUP BY d.full_date
    """,
    f"""
    INSERT INTO mart.category_sales (category, orders, items, revenue)
    SELECT COALESCE(p.category_en, p.category_pt, 'unknown'),
           COUNT(DISTINCT f.order_id),
           COUNT(*),
           SUM(f.price)
    FROM dw.fact_order_items f
    LEFT JOIN dw.dim_product p ON p.product_key = f.product_key
    WHERE f.order_status NOT IN {NOT_SOLD}
    GROUP BY 1
    """,
]

with DAG(
    dag_id="olist_sales_mart",
    description="Sales mart + KPI export, refreshed whenever the fact table changes",
    schedule=[FACT_ORDER_ITEMS],            # <- no cron: an Asset event starts this DAG
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["capstone", "olist", "mart"],
) as dag:

    # 1. one transaction: the mart is never half-refreshed
    refresh_mart = SQLExecuteQueryOperator(
        task_id="refresh_mart",
        conn_id=CONN,
        sql=REFRESH_SQL,
    )

    # 2. reconcile: the mart must add up to the fact (a DQ gate for the mart)
    check_mart = SQLCheckOperator(
        task_id="check_mart",
        conn_id=CONN,
        sql=f"""
            SELECT (SELECT ROUND(COALESCE(SUM(revenue), 0), 2) FROM mart.daily_sales)
                 = (SELECT ROUND(COALESCE(SUM(f.price), 0)::numeric, 2)
                    FROM dw.fact_order_items f
                    JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
                    WHERE f.order_status NOT IN {NOT_SOLD})
        """,
    )

    # 3. CSV for people who live in Excel / Power BI
    @task
    def export_kpi_csv() -> dict:
        hook = PostgresHook(postgres_conn_id=CONN)
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        hook.copy_expert(
            "COPY (SELECT sales_date, orders, items, revenue, freight, avg_order_value "
            "FROM mart.daily_sales ORDER BY sales_date) TO STDOUT WITH CSV HEADER",
            str(OUTPUT),
        )
        days, orders, revenue, last_day = hook.get_first("""
            SELECT COUNT(*), COALESCE(SUM(orders), 0), COALESCE(SUM(revenue), 0), MAX(sales_date)
            FROM mart.daily_sales
        """)
        top = hook.get_records("""
            SELECT category, revenue FROM mart.category_sales
            ORDER BY revenue DESC LIMIT 5
        """)
        kpi = {
            "days": days,
            "orders": int(orders),
            "revenue": f"{revenue:,.2f}",
            "last_day": str(last_day),
            "top_categories": [(c, f"{r:,.2f}") for c, r in top],
            "csv": "data/output/" + OUTPUT.name,
        }
        print(kpi)
        return kpi

    kpi = export_kpi_csv()

    # 4. the headline numbers by email
    email_report = EmailOperator(
        task_id="email_report",
        to=EMAIL_TO,
        from_email=EMAIL_FROM,
        subject="[olist mart] refreshed · revenue "
                "{{ ti.xcom_pull(task_ids='export_kpi_csv')['revenue'] }}",
        html_content="""
            {% set k = ti.xcom_pull(task_ids='export_kpi_csv') %}
            <h3>Sales mart refreshed</h3>
            <p>Started by the fact table update (Asset olist_fact_order_items).</p>
            <table border="1" cellpadding="4" cellspacing="0">
              <tr><td>Days</td><td>{{ k['days'] }}</td></tr>
              <tr><td>Orders</td><td>{{ k['orders'] }}</td></tr>
              <tr><td>Revenue</td><td>{{ k['revenue'] }}</td></tr>
              <tr><td>Latest sales day</td><td>{{ k['last_day'] }}</td></tr>
            </table>
            <p><b>Top 5 categories</b></p>
            <ol>{% for c, r in k['top_categories'] %}<li>{{ c }}: {{ r }}</li>{% endfor %}</ol>
            <p>CSV: {{ k['csv'] }}</p>
        """,
    )

    refresh_mart >> check_mart >> kpi >> email_report
