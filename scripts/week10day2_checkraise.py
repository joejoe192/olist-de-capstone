import pandas as pd

class DataQualityError(Exception):
    pass

df = pd.DataFrame({"price": [59.9, None, 10.0]})

n = int(df["price"].isna().sum())
if n > 0:
    raise DataQualityError(f"not_null(price): {n} rows")
print("Loaded into Postgres!")