# Homework: Olist Star Schema with the TaskFlow API

**Data Engineering Fundamentals · Module 6 · Week 11 · Day 2**

Build an Airflow DAG that loads **4 dimensions** and **3 fact tables**, with the dimensions running in parallel and then the facts running in parallel.

Use `simple_etl_dag.py` from class as your starting point. It already loads the 4 dimensions and `fact_order_items`. Your new work is to add **`fact_payment`** and **`fact_review`**.

## What you will practise

- Writing tasks with the TaskFlow API (`@dag` and `@task`)
- Running tasks in parallel
- Choosing the grain of a fact table
- Checking that the loaded data is correct

## Task flow

```mermaid
flowchart LR
    C["check_tables"] --> E["extract"] --> T["transform"]
    T --> D1["load_dim_customer"]
    T --> D2["load_dim_product"]
    T --> D3["load_dim_seller"]
    T --> D4["load_dim_date"]
    D1 & D2 & D3 & D4 --> F1["load_fact_order_items"]
    D1 & D2 & D3 & D4 --> F2["load_fact_payment"]
    D1 & D2 & D3 & D4 --> F3["load_fact_review"]
    F1 & F2 & F3 --> K["check_load"]
```

| Task | Layer | What it does |
|---|---|---|
| 1. `extract` | raw | Reads the `raw` tables and copies them to `staging`, unchanged |
| 2. `transform` | staging | Cleans the data and prepares the dimensions and facts |
| 3. `load_dim_*` | dw | Loads the 4 dimensions, **in parallel** |
| 4. `load_fact_*` | dw | Loads the 3 facts, **in parallel**, after all dimensions finish |

Keep `check_tables` at the start and `check_load` at the end, as in the class DAG.

## Fact tables

| Fact table | One row is | Unique key |
|---|---|---|
| `dw.fact_order_items` | One item in one order | `order_id`, `order_item_id` |
| `dw.fact_payment` | One payment for one order | `order_id`, `payment_sequential` |
| `dw.fact_review` | One review for one order | `review_id`, `order_id` |

Suggested columns for the new tables:

| `dw.fact_payment` | `dw.fact_review` |
|---|---|
| `order_id` | `review_id` |
| `payment_sequential` | `order_id` |
| `customer_key` | `customer_key` |
| `purchase_date_key` | `review_date_key` |
| `payment_type` | `review_score` |
| `payment_installments` | |
| `payment_value` | |

The payment and review data has no `customer_id`. Join to `orders` on `order_id` to get it, then look up `customer_key`.

## Steps

### 1. Prepare the tables

- Check that the payment and review CSV files are loaded in the `raw` schema. This README calls the tables `raw.order_payments` and `raw.order_reviews`; use your own names if they are different.
- Write `CREATE TABLE` scripts for `dw.fact_payment` and `dw.fact_review`, each with a **primary key** on its unique key.

### 2. Copy the class DAG

Copy `simple_etl_dag.py` to a new file, such as `homework_etl_dag.py`, and change the `dag_id`. Each DAG needs its own `dag_id`.

### 3. Extend `extract`

Add the two new raw tables to `RAW_COLS`.

### 4. Extend `transform`

- Convert `payment_value`, `payment_installments` and `review_score` to numbers.
- Join payments and reviews to `orders`.
- Write one staging table for each new fact.
- Make sure `dim_date` also covers the dates used by the payments and reviews. The class DAG builds it only from the order items.

### 5. Load the facts in parallel

Change `load_fact` so that it takes a table name, in the same way as `load_dim(name)`. Then connect the tasks:

```python
dims = [load_dim.override(task_id=f"load_dim_{n}")(n) for n in DIMS]
facts = [load_fact.override(task_id=f"load_fact_{n}")(n) for n in FACTS]

check_tables() >> extract() >> transform() >> dims

check = check_load()
for fact in facts:
    dims >> fact >> check
```

`dims >> facts` gives an error, because Airflow cannot connect one list directly to another list. The loop solves this.

### 6. Extend the checks

- `check_tables`: include the new raw and dw tables.
- `check_load`: for each fact, compare staging with dw. Check the row count and one total, such as `SUM(payment_value)` or `SUM(review_score)`.

## Rules

- **Use the TaskFlow API** for every task.
- **Do not pass DataFrames between tasks.** Save data in staging, and return only small values such as row counts.
- **The DAG must be safe to run twice.** The second run must not add duplicate rows.
- **Raise an error when a check fails.** A `print` does not stop the DAG.
- **Never put passwords in the code.** Use the `olist_dw` Airflow connection.

## Common mistakes

| Mistake | What happens |
|---|---|
| Using only `review_id` as the unique key | Fails, because the same `review_id` can appear for more than one order |
| Using only `order_id` as the payment key | Fails or loses rows, because one order can have several payments |
| Joining the fact tables directly on `order_id` | Rows multiply and totals are too high. Aggregate each fact to one row per order first |
| Loading facts before the dimensions finish | Surrogate keys are missing |

## Check your result

Run the DAG **twice**. The counts must be the same after both runs:

```sql
SELECT 'fact_order_items' AS table_name, COUNT(*) AS row_count FROM dw.fact_order_items
UNION ALL
SELECT 'fact_payment', COUNT(*) FROM dw.fact_payment
UNION ALL
SELECT 'fact_review', COUNT(*) FROM dw.fact_review;
```

Then answer these questions with SQL:

1. Which payment type has the highest total value?
2. What is the average review score for each month?
3. Which 5 customer states have the lowest average review score?

## What to submit

- [ ] DAG file
- [ ] `CREATE TABLE` scripts for the two new facts
- [ ] Screenshot of the Airflow graph with every task green
- [ ] Screenshot of the row counts after the second run
- [ ] SQL and results for the 3 questions
- [ ] A short README that explains your grain choices in your own words

Push everything to your GitHub repo and send the link.

**Due date:** _add the date here_
