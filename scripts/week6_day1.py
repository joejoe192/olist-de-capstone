
import os
import logging
import pandas as pd

from pathlib import Path
from dotenv import load_dotenv

# 1. Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
log = logging.getLogger(__name__)

# 2. Project configuration
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

data_dir = os.getenv("DATA_DIR")

if not data_dir:
    raise ValueError("DATA_DIR is missing in .env")

DATA_DIR = BASE_DIR / data_dir

INPUT_FILE = DATA_DIR / "olist_orders_dataset.csv"
OUTPUT_FILE = DATA_DIR / "olist_orders_cleaned.csv"

# 3. Read Olist dataset
df = pd.read_csv(INPUT_FILE)

log.info(f"Loaded {len(df)} orders")

# 4. Convert datetime columns
DATE_FORMAT = "%d/%m/%Y %H:%M"

datetime_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for col in datetime_columns:
    df[col] = pd.to_datetime(
        df[col],
        format=DATE_FORMAT,
        errors="coerce"
    )

log.info("Datetime conversion completed")

# 5. Remove rows without delivery date
before = len(df)

df = df.dropna(
    subset=["order_delivered_customer_date"]
).copy()

dropped = before - len(df)

log.warning(
    f"Dropped {dropped} rows with no delivery date"
)

# 6. Save cleaned dataset
df.to_csv(OUTPUT_FILE, index=False)

log.info(f"Saved cleaned dataset to {OUTPUT_FILE}")
log.info(f"Final row count: {len(df)}")
