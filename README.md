# Olist Data Pipeline

An incremental ETL pipeline that loads the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into a PostgreSQL star schema. Transformations are written in Python (pandas), orchestrated by Apache Airflow, and protected by three data quality gates.

**Highlights**

- **Incremental:** only orders purchased after the last watermark are processed
- **Quality gates:** bad files stop the run, and bad rows go to quarantine with a reason
- **Safe to re-run:** running the pipeline twice does not create duplicates
- **Traceable:** every run is recorded in log, check and quarantine tables under one `run_id`
- **Alerts:** success and failure emails, with the failure reason included

## Architecture

```mermaid
flowchart LR
    CSV["6 Olist CSV files"] --> G1{"Gate 1: files"}
    G1 --> T["Transform with pandas"]
    T --> G2{"Gate 2: rows"}
    G2 -->|good rows| STG[("staging")]
    G2 -->|bad rows| Q[("quarantine")]
    STG --> D["Load dimensions, build fact"]
    D --> G3{"Gate 3: fact"}
    G3 -->|pass| DW[("dw star schema")]
    G3 -->|fail| R["Rollback"]
```

The Airflow DAG `olist_etl` runs these tasks in order:

```
gate1_raw → gate2_staging → [ load_dim_customer, load_dim_product, load_dim_seller ] → gate3_fact → summarize → email_success
```

| Task | What it does |
|---|---|
| `gate1_raw` | Checks the CSV files. Loads no data |
| `gate2_staging` | Transforms the new rows, checks them, and loads `staging` (transaction 1) |
| `load_dim_customer`, `load_dim_product`, `load_dim_seller` | Read `staging` and add new rows to one dimension each, in parallel (one transaction each) |
| `gate3_fact` | Reads `staging` and the dimension keys, loads the fact, checks the result, and moves the watermark (last transaction) |
| `summarize` | Collects the loaded and quarantined row counts for this run |
| `email_success` | Emails the summary |

Each Airflow task is a separate process, so DataFrames cannot be passed from one task to the next. `staging` is the hand-off between them.

**Schedule:** every day at 10:00 (Asia/Bangkok), one active run at a time, no catch-up.

## Tech stack

Python · pandas · psycopg2 · PostgreSQL · Apache Airflow 3 · Docker Compose · Mailpit (local email testing)

## Project structure

```
.
├── dags/
│   └── olist_etl.py            # Airflow DAG
├── scripts/
│   └── etl_pipeline.py         # the ETL: gate1, staging, dim_* and fact steps
├── sql/                        # TODO: confirm the folder and list your DDL scripts
├── data/
│   ├── raw/                    # Olist CSV files (not committed)
│   └── corrupted/              # bad files for testing the gates
├── logs/                       # created automatically (not committed)
├── docker-compose.yaml
├── .env                        # your settings (not committed)
└── README.md
```

## Data model

**Grain:** one row in `dw.fact_order_items` is **one item in one order**, unique on (`order_id`, `order_item_id`).

```mermaid
erDiagram
    dim_customer ||--o{ fact_order_items : customer_key
    dim_product  ||--o{ fact_order_items : product_key
    dim_seller   ||--o{ fact_order_items : seller_key
    dim_date     ||--o{ fact_order_items : "purchase, delivered, estimated"

    fact_order_items {
        text order_id
        int order_item_id
        int customer_key
        int product_key
        int seller_key
        int purchase_date_key
        int delivered_date_key
        int estimated_date_key
        text order_status
        numeric price
        numeric freight_value
    }
    dim_customer {
        int customer_key
        text customer_id
        text customer_unique_id
        text zip_code_prefix
        text city
        text state
    }
    dim_product {
        int product_key
        text product_id
        text category_pt
        text category_en
        int weight_g
        int photos_qty
    }
    dim_seller {
        int seller_key
        text seller_id
        text zip_code_prefix
        text city
        text state
    }
    dim_date {
        int date_key
        date full_date
    }
```

- `dim_date` is used three times: for the purchase, delivered and estimated delivery dates.
- `delivered_date_key = -1` means the order has not been delivered.
- `customer_id` is different for every order. Use `customer_unique_id` to count real customers.

## Data quality gates

| Gate | Checks | If a check fails |
|---|---|---|
| **1. Files** | File exists, is not empty, has the required columns, and has numeric price, freight and item number columns | Stop |
| **2. Keys** | IDs are unique; order IDs are not null | Stop |
| **2. Rows** | Valid price (0.01 to 10,000), freight, status and dates; known customer, product and seller | Quarantine the row |
| **2. Limit** | Bad rows are no more than 1% of the batch, or 10 rows, whichever is larger | Stop |
| **3. Fact, before insert** | Row count and `SUM(price)` match staging; no unknown customer, product, seller or purchase date | Stop and roll back |
| **3. Fact, after insert** | Rows inserted = rows expected | Stop and roll back |

When an order is quarantined, its items are quarantined too.

### Monitoring tables

| Table | Contents |
|---|---|
| `staging.etl_control` | The current watermark |
| `staging.etl_log` | One row per step: status, row counts, watermark and message |
| `staging.dq_results` | The result of every quality check |
| `staging.orders_quarantine`, `staging.order_items_quarantine` | Rejected rows and the reason |

Logs, check results and quarantined rows use a separate database connection, so they are kept even when a step rolls back.

## Getting started

### Prerequisites

- Docker and Docker Compose
- Python 3
- A PostgreSQL database

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd <your-repo-folder>
```

### 2. Download the data

Download the dataset from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and put these files in `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `product_category_name_translation.csv`

### 3. Create the `.env` file

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=olist_dw
DB_USER=your_user
DB_PASSWORD=your_password
DATA_DIR=data/raw
```

Never commit this file.

### 4. Create the database tables

Run the DDL scripts before the first run. <!-- TODO: add the exact command and file names -->

These must already exist:

- Schemas `staging` and `dw`
- `staging.orders`, `staging.order_items`, `staging.etl_control`, `staging.etl_log`
- `dw.dim_customer`, `dw.dim_product`, `dw.dim_seller`, `dw.fact_order_items`
- `dw.dim_date`, **already filled** with dates covering the dataset

The pipeline creates the remaining staging, quality check and quarantine tables itself.

### 5. Run without Airflow

```bash
pip install pandas psycopg2-binary python-dotenv
python scripts/etl_pipeline.py
```

To run one step at a time, use the same `--run-id` for all of them:

```bash
python scripts/etl_pipeline.py --step gate1        --run-id demo1
python scripts/etl_pipeline.py --step staging      --run-id demo1
python scripts/etl_pipeline.py --step dim_customer --run-id demo1
python scripts/etl_pipeline.py --step dim_product  --run-id demo1
python scripts/etl_pipeline.py --step dim_seller   --run-id demo1
python scripts/etl_pipeline.py --step fact         --run-id demo1
```

Exit code `0` means success and `1` means failure.

### 6. Run with Airflow

```bash
docker compose up -d
```

The project folder must be mounted at `/opt/airflow/project`, and the Airflow image needs `pandas`, `psycopg2` and `python-dotenv`.

In the Airflow UI, create two connections:

| Connection ID | Type | Settings |
|---|---|---|
| `olist_dw` | Postgres | Host `host.docker.internal`, plus your port, database, user and password |
| `smtp_default` | SMTP | Your mail server, for example Mailpit |

Then unpause and trigger `olist_etl`. With Mailpit, read the emails at <http://localhost:8025>.

## Testing the quality gates

If the data is already loaded, the watermark must be moved back first. Otherwise there are no new orders, and Gate 2 has nothing to check.

**1. Reset the watermark (development database only):**

```sql
DELETE FROM staging.etl_control WHERE table_name = 'etl_pipeline';
```

This is safe for the fact table, because rows that are already loaded are skipped.

**2. Run with the test file:**

```bash
python scripts/etl_pipeline.py --items data/corrupted/five_bad_prices.csv
```

In Airflow, trigger the DAG with `items_file = data/corrupted/five_bad_prices.csv`.

**Expected:** the run succeeds, and the 5 bad items go to quarantine because 5 is below the stop limit.

**3. Check the result:**

```sql
SELECT dq_reason, COUNT(*)
FROM staging.order_items_quarantine
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
GROUP BY dq_reason;
```

## If a run fails

1. Read the reason in the failure email or in `staging.etl_log`.
2. Fix the cause.
3. In Airflow, clear the failed task **and its downstream tasks**.

If only a `load_dim_*` task or `gate3_fact` failed, the staging data is still there, so the CSV files are not read again.

## Example analysis

**Monthly revenue**

```sql
SELECT date_trunc('month', d.full_date)::date AS month,
       SUM(f.price)                           AS revenue,
       COUNT(DISTINCT f.order_id)             AS orders
FROM dw.fact_order_items f
JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1
ORDER BY 1;
```

**Top 10 product categories by revenue**

```sql
SELECT COALESCE(p.category_en, p.category_pt, 'Unknown') AS category,
       SUM(f.price)                                      AS revenue
FROM dw.fact_order_items f
JOIN dw.dim_product p ON p.product_key = f.product_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1
ORDER BY revenue DESC
LIMIT 10;
```

**Late delivery rate by customer state** (compares dates, not times)

```sql
SELECT c.state,
       COUNT(DISTINCT f.order_id) AS delivered_orders,
       ROUND(100.0 * COUNT(DISTINCT f.order_id)
                     FILTER (WHERE dd.full_date > ed.full_date)
             / COUNT(DISTINCT f.order_id), 1) AS late_pct
FROM dw.fact_order_items f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_date dd    ON dd.date_key = f.delivered_date_key
JOIN dw.dim_date ed    ON ed.date_key = f.estimated_date_key
WHERE f.delivered_date_key <> -1
  AND f.estimated_date_key <> -1
GROUP BY c.state
ORDER BY late_pct DESC;
```

## Design decisions

- **The watermark moves last.** It is updated in the same transaction as the fact load, so a failed load never skips data.
- **Dimensions load before the fact, in separate tasks.** The fact needs their surrogate keys. If the fact load fails, the new dimension rows stay, and the next run skips them.
- **Quarantine instead of stopping for every bad row.** A few typing errors should not block a whole load, but many errors usually mean the source is broken.
- **The minimum limit is 10 bad rows.** In a small batch, 1% could be less than one row, so a single error would stop the run.
- **No automatic retries.** A failed quality check would fail again with the same data.

## Known limitations

- **Loaded orders are not updated.** If an order's status or delivery date changes later, the fact table keeps the old value.
- **Late data is missed.** Orders arriving with a purchase date at or before the watermark are not loaded, and neither are new items for an order that has already been processed.
- **Quarantined rows are not reloaded automatically.** The watermark moves past them, so they must be corrected and reprocessed.
- **Invalid purchase dates are quarantined only on the first full load.** In later incremental runs, those orders are skipped without being recorded.
- **Dimensions are insert-only.** Changes to existing customers, products or sellers are not applied.

## Next steps

- Record orders with an invalid purchase date on every run
- Reprocess a recent window of orders to pick up late data and status changes
- Add a process for reloading corrected quarantine rows
- Add automated tests for the transformations and quality rules

## Data source

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), published on Kaggle. See the dataset page for its licence.
