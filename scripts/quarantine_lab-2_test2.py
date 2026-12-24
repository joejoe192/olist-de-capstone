"""
Week 10 · Day 2 · LAB — Quarantine in code (slides 13–14)
---------------------------------------------------------------------
Reads the real Olist order_items CSV, splits good rows from bad rows,
keeps the bad rows in staging.order_items_quarantine and loads the good
rows into staging.order_items_lab. Then checks the totals in Postgres.

ဒီ lab က ဘာလုပ်လဲ:
  1. Olist order_items CSV ကို ဖတ်တယ်
  2. Row ကောင်း နဲ့ row မှား ကို ခွဲတယ်
  3. Row မှားကို staging.order_items_quarantine ထဲ သိမ်းတယ် (သက်သေအဖြစ်)
  4. Row ကောင်းကို staging.order_items_lab ထဲ load လုပ်တယ်
  5. နောက်ဆုံး Postgres ထဲမှာ အရေအတွက် ကိုက်မကိုက် စစ်တယ်
     (loaded + quarantined = file ထဲက row အရေအတွက်)

Run one scenario at a time while you teach:
သင်တဲ့အခါ scenario တစ်ခုချင်း run ပါ:

    python scripts/quarantine_lab.py clean   # the real file: nothing to quarantine
                                             # မူရင်း file: row မှား မရှိ
    python scripts/quarantine_lab.py few     # 10 bad rows: quarantine them, load the rest
                                             # row မှား 10 ကြောင်း: quarantine လုပ်၊ ကျန်တာ load
    python scripts/quarantine_lab.py many    # prices x100: over 1% -> fail fast, load nothing
                                             # ဈေးနှုန်း x100: 1% ကျော် -> ချက်ချင်းရပ်၊ ဘာမှ မ load
    python scripts/quarantine_lab.py crash   # 10 bad rows, then the load crashes:
                                             # quarantine is KEPT, the load rolls back
                                             # load လုပ်နေတုန်း crash: quarantine ကျန်၊ load က rollback

Safe for the course database:
course database အတွက် စိတ်ချရ:
  - the CSV file is only read; every scenario breaks a COPY in memory
    (CSV ကို ဖတ်ရုံပဲ၊ memory ထဲက copy ကိုပဲ ဖျက်ဆီးတာ)
  - good rows go to staging.order_items_lab, NOT to staging.order_items
    (တကယ့် staging.order_items ကို မထိ)
  - only staging.order_items_lab and staging.order_items_quarantine are written

Connection settings come from .env (same as the Week 5 ETL).
DB ချိတ်ဖို့ setting တွေက .env ထဲက ယူတယ် (Week 5 ETL နဲ့ အတူတူ)။
"""

import os                                  # environment variable ဖတ်ဖို့
import sys                                 # command line argument နဲ့ exit code အတွက်
from pathlib import Path                   # file path တွေကို လွယ်လွယ် ကိုင်ဖို့
from urllib.parse import quote_plus        # password ထဲက @ # စတဲ့ စာလုံးတွေကို URL အတွက် encode လုပ်ဖို့
from uuid import uuid4                     # run တစ်ခုချင်းအတွက် ID အသစ် ထုတ်ဖို့

import pandas as pd
from dotenv import load_dotenv             # .env file ကို ဖတ်ဖို့
from sqlalchemy import create_engine, text

# ---------- Config ----------
# ---------- Setting များ ----------

# ဒီ script ရဲ့ folder ရဲ့ အပေါ် folder (project folder) ကို ယူတယ်
#   project/scripts/quarantine_lab.py  ->  project/
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")             # project/.env ထဲက DB_USER, DB_PASSWORD ... ကို ဖတ်

# CSV file ရှိတဲ့ နေရာ (.env မှာ DATA_DIR မပါရင် data/raw ကို သုံး)
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
ITEMS_FILE = DATA_DIR / "olist_order_items_dataset.csv"

# Postgres ချိတ်ဖို့ URL
#   postgresql+psycopg2://user:password@host:port/dbname
DB_URL = (f"postgresql+psycopg2://{os.getenv('DB_USER')}:{quote_plus(os.getenv('DB_PASSWORD'))}"
          f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}")

# ဒီ lab မှာ သုံးမယ့် column တွေ
COLUMNS = ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]
MAX_BAD_SHARE = 0.01                     # more than 1% bad -> stop the run
                                         # row မှား 1% ထက် ကျော်ရင် run ကို ရပ်
RUN_ID = str(uuid4())                    # one id per run, on every saved row
                                         # run တစ်ခါကို ID တစ်ခု၊ သိမ်းတဲ့ row တိုင်းမှာ ပါမယ်
                                         # -> ဘယ် run က ထည့်ခဲ့လဲ ပြန်ရှာလို့ ရ


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""
    # ကိုယ်ပိုင် error အမျိုးအစား:
    #   DataQualityError = data မှားလို့ (source file ကို ပြင်ရမယ်)
    #   တခြား Exception  = code/DB မှားလို့ (code ကို ပြင်ရမယ်)
    # ဒီလို ခွဲထားမှ main() ထဲမှာ except နှစ်မျိုး ခွဲဖမ်းလို့ ရတယ်


# ---------- SQL ----------
# Slide 14: TEXT everywhere, so a value that broke a type still fits
# Slide 14: column အားလုံး TEXT ထားတယ်။ ဘာလို့လဲဆိုတော့ ဂဏန်းနေရာမှာ "abc"
# လို value မှားဝင်လာရင်တောင် quarantine table ထဲ ထည့်လို့ ရအောင်ပါ
CREATE_QUARANTINE_SQL = """
CREATE TABLE IF NOT EXISTS staging.order_items_quarantine (
    order_id        TEXT,
    order_item_id   TEXT,
    product_id      TEXT,
    seller_id       TEXT,
    price           TEXT,     -- any bad value fits
    freight_value   TEXT,
    dq_reason       TEXT NOT NULL,           -- ဘာကြောင့် မှားလဲ (ဥပမာ bad_price;)
    run_id          UUID NOT NULL,           -- ဘယ် run က ထည့်လဲ
    quarantined_at  TIMESTAMP DEFAULT now()  -- ဘယ်အချိန် ထည့်လဲ
);
"""

# Where the good rows go in this lab (a copy of the real staging table)
# Row ကောင်းတွေ ဝင်မယ့် table (တကယ့် staging table ကို မထိအောင် copy သီးသန့်)
# ဒီမှာတော့ data type အမှန် (INTEGER, NUMERIC) သုံးတယ်
CREATE_LAB_SQL = """
CREATE TABLE IF NOT EXISTS staging.order_items_lab (
    order_id       TEXT,
    order_item_id  INTEGER,
    product_id     TEXT,
    seller_id      TEXT,
    price          NUMERIC(10,2),
    freight_value  NUMERIC(10,2),
    run_id         UUID NOT NULL,
    PRIMARY KEY (order_id, order_item_id)    -- row ထပ်ဝင်ရင် error တက်မယ်
);
"""


# ---------- Slide 13: split good rows from bad rows ----------
# ---------- Slide 13: row ကောင်း နဲ့ row မှား ခွဲခြင်း ----------
def split_bad_rows(df):
    # row တိုင်းအတွက် အလွတ် "" စာသား တစ်ခုစီ ပြင်ထားတယ် (အမှား စာရင်း မှတ်ဖို့)
    reason = pd.Series("", index=df.index)

    # Rule 1: price က 0.01 နဲ့ 10000 ကြား မဟုတ်ရင် "bad_price;" ထည့်
    #   ~ = NOT ။ between() က NaN ဆိုရင် False ပြန်ပေးလို့ ~ နဲ့ဆို NaN ကိုပါ ဖမ်းမိတယ်
    reason[~df["price"].between(0.01, 10000)] += "bad_price;"

    # Rule 2: freight_value က အနုတ် ဆိုရင် "bad_freight;" ထည့်
    reason[df["freight_value"] < 0] += "bad_freight;"

    # reason မှာ စာ တစ်ခုခု ရှိရင် = row မှား (True)
    # rule နှစ်ခုလုံး မှားရင် "bad_price;bad_freight;" ဖြစ်မယ်
    bad = reason != ""

    # ပြန်ပေးတာ နှစ်ခု:
    #   df[~bad]  -> row ကောင်းတွေ
    #   df[bad]   -> row မှားတွေ + dq_reason column အသစ်
    return df[~bad], df[bad].assign(dq_reason=reason[bad])


# ---------- Save and load ----------
# ---------- သိမ်းခြင်း နဲ့ load လုပ်ခြင်း ----------

# Quarantine table ထဲ ထည့်ဖို့ လိုတဲ့ column ကိုပဲ ယူ၊
# အကုန် စာသား ပြောင်း (value မရှိရင် NULL ထား)၊ ပြီးရင် ဒီ run ရဲ့ id ကို ထည့်
def save_quarantine(engine, bad):
    """Its OWN transaction: the evidence is kept even if the load fails later."""
    # သူ့ transaction နဲ့သူ သီးသန့် -> နောက်မှ load fail ဖြစ်လည်း သက်သေ ကျန်မယ်

    # astype("string") = pandas string type ။ NaN ကို "nan" စာလုံး မဖြစ်စေဘဲ
    # NULL အဖြစ် ထားပေးတယ် (astype(str) သုံးရင် "nan" ဖြစ်သွားမယ်)
    rows = bad[COLUMNS + ["dq_reason"]].astype("string")   # TEXT; missing stays NULL
    rows["run_id"] = RUN_ID                                  # row တိုင်းမှာ ဒီ run ရဲ့ ID

    with engine.begin() as conn:   # transaction 1 ခု: block ပြီးရင် COMMIT, error ဆို ROLLBACK
        conn.exec_driver_sql(CREATE_QUARANTINE_SQL)          # table မရှိရင် ဆောက်
        # if_exists="append" = ရှိပြီးသား row တွေ မဖျက်ဘဲ နောက်က ဆက်ထည့်
        #   ("replace" သုံးရင် table ကို ဖျက်ပြီး ပြန်ဆောက်လို့ run အဟောင်းတွေ ပျောက်မယ်)
        # index=False = pandas ရဲ့ index column ကို မထည့်
        rows.to_sql("order_items_quarantine", conn, schema="staging",
                    if_exists="append", index=False)
    # ဒီနေရာရောက်ရင် COMMIT ဖြစ်ပြီးပြီ
    print(f"  saved {len(rows):,} rows to staging.order_items_quarantine (committed)")


def load(engine, good, crash=False):
    """One transaction: full refresh of the lab table, all or nothing."""
    # transaction တစ်ခုတည်း: အကုန်ဝင် သို့မဟုတ် ဘာမှ မဝင် (all or nothing)
    with engine.begin() as conn:   # transaction 1 ခု
        conn.exec_driver_sql(CREATE_LAB_SQL)                    # table မရှိရင် ဆောက်
        conn.exec_driver_sql("TRUNCATE staging.order_items_lab")  # အဟောင်းကို ရှင်း (full refresh)

        # row ကောင်းတွေမှာ run_id column ထည့်ပြီး table ထဲ ထည့်
        # chunksize=10_000 = တစ်ခါ row 10,000 စီ ပို့ (memory မများအောင်)
        good[COLUMNS].assign(run_id=RUN_ID).to_sql(   # အသစ် ထည့်
            "order_items_lab", conn, schema="staging",
            if_exists="append", index=False, chunksize=10_000)

        # crash scenario: row တွေ ထည့်ပြီးမှ error အတင်း ဖြစ်စေတယ်
        # -> with block ထဲမှာ error တက်လို့ TRUNCATE ရော INSERT ရော ROLLBACK ဖြစ်မယ်
        #    table က run မလုပ်ခင်အတိုင်း ပြန်ဖြစ်မယ်
        if crash:
            raise RuntimeError("simulated crash in the middle of the load")
        #DB connection ပြတ်တာ၊ disk ပြည့်တာ၊ code မှားတာလို မမျှော်လင့်ထားတဲ့ error with block ထဲမှာမို့ rollback
    # ဒီနေရာရောက်ရင် COMMIT ဖြစ်ပြီးပြီ
    print(f"  loaded {len(good):,} rows into staging.order_items_lab (committed)")


def reconcile(engine, rows_in_file):
    """Check the totals afterwards: loaded + quarantined = rows in the file."""
    # Reconciliation = စာရင်းကိုက်ခြင်း
    # Python က "load ပြီးပြီ" လို့ ပြောတာကို မယုံဘဲ Postgres ထဲမှာ တကယ် ရေတွက်တယ်

    # engine.connect() = ဖတ်ရုံပဲမို့ begin() မလို
    with engine.connect() as conn:
        # ဒီ run (RUN_ID) နဲ့ load ဝင်သွားတဲ့ row အရေအတွက်
        # :r = parameter (SQL injection မဖြစ်အောင် value ကို သီးသန့် ပို့)
        loaded = conn.execute(text(
            "SELECT COUNT(*) FROM staging.order_items_lab WHERE run_id = :r"),
            {"r": RUN_ID}).scalar()            # scalar() = ရလဒ် တန်ဖိုး တစ်ခုတည်း ယူ

        # ဒီ run နဲ့ quarantine ဝင်သွားတဲ့ row အရေအတွက်
        quarantined = conn.execute(text(
            "SELECT COUNT(*) FROM staging.order_items_quarantine WHERE run_id = :r"),
            {"r": RUN_ID}).scalar()

        # အမှား အမျိုးအစား အလိုက် ဘယ်နှစ်ကြောင်းစီ
        reasons = conn.execute(text("""
            SELECT dq_reason, COUNT(*) FROM staging.order_items_quarantine
            WHERE run_id = :r GROUP BY dq_reason ORDER BY dq_reason"""),
            {"r": RUN_ID}).all()               # all() = row အားလုံး ယူ

    # ရလဒ် ပြခြင်း  (:>8, = ညာဘက်ကပ်၊ နေရာ 8 လုံး၊ ထောင်ဂဏန်း ကော်မာ)
    print(f"\nIn Postgres for run {RUN_ID[:8]}…")
    print(f"  loaded      {loaded:>8,}")
    print(f"  quarantined {quarantined:>8,}   {dict(reasons) if reasons else ''}")
    print(f"  total       {loaded + quarantined:>8,}   rows in file: {rows_in_file:,}")

    # စာရင်း ကိုက်လား
    if loaded + quarantined == rows_in_file:
        print("  -> totals match: nothing vanished")             # row တစ်ကြောင်းမှ မပျောက်
    else:
        print("  -> totals DO NOT match: rows vanished (or the load rolled back)")
        # မကိုက်ရင် = row ပျောက်သွားတယ် (သို့) load က rollback ဖြစ်သွားတယ်


# ---------- Scenarios: break a COPY of the real file ----------
# ---------- Scenario များ: မူရင်း file ရဲ့ copy ကို ဖျက်ဆီးခြင်း ----------
def make_data(scenario):
    df = pd.read_csv(ITEMS_FILE)      # CSV ကို memory ထဲ ဖတ် (file ကိုယ်တိုင် မပြောင်း)

    if scenario in ("few", "crash"):
        # row 10 ကြောင်း မှားအောင် လုပ်  (.loc[0:4] = row 0 ကနေ 4 အထိ၊ 4 ပါ = 5 ကြောင်း)
        df.loc[0:4, "price"] = -10              # 5 negative prices      ဈေး အနုတ် 5 ကြောင်း
        df.loc[10:12, "freight_value"] = -1     # 3 negative freights    ပို့ခ အနုတ် 3 ကြောင်း
        df.loc[20:21, ["price", "freight_value"]] = [-10, -1]   # 2 rows break BOTH rules
                                                                # rule နှစ်ခုလုံး မှား 2 ကြောင်း
        print("Broken copy: 5 bad prices, 3 bad freights, 2 rows with both (10 bad rows)")

    elif scenario == "many":
        # ဈေးနှုန်း အားလုံးကို 100 နဲ့ မြှောက် (reais အစား centavos နဲ့ ပို့လာသလို)
        # -> 10000 ကျော်တဲ့ row တွေ 1% ထက် များလာမယ်
        df["price"] = df["price"] * 100         # centavos instead of reais
        print("Broken copy: every price x100 (centavos instead of reais)")

    else:
        print("The real file, unchanged")       # clean: ဘာမှ မပြောင်း
    return df


# ---------- Main: pipeline တစ်ခုလုံးရဲ့ အစီအစဉ် ----------
def main():
    # ① Scenario ရွေး: command line က ယူ၊ မပါရင် "clean"
    #    python quarantine_lab.py few  ->  sys.argv = ["quarantine_lab.py", "few"]
    scenario = sys.argv[1] if len(sys.argv) > 1 else "clean"
    print(f"===== quarantine lab: {scenario}  (run {RUN_ID[:8]}…) =====")

    # ② DB ချိတ်ပြီး table နှစ်ခုလုံး အရင် ဆောက်
    #    (clean မှာ save_quarantine ကို မခေါ်လို့ quarantine table မရှိရင်
    #     နောက်ဆုံး reconcile မှာ "table does not exist" error တက်မှာမို့)
    engine = create_engine(DB_URL)
    with engine.begin() as conn:                      # both tables exist before we start
        conn.exec_driver_sql(CREATE_QUARANTINE_SQL)
        conn.exec_driver_sql(CREATE_LAB_SQL)

    # ③ Data ယူ (try အပြင်မှာမို့ ဒီမှာ error တက်ရင် အောက်က except က မဖမ်း)
    df = make_data(scenario)

    try:
        # ④-1 Row ကောင်း / row မှား ခွဲ
        good, bad = split_bad_rows(df)
        print(f"  split: {len(good):,} good, {len(bad):,} bad of {len(df):,}")

        # ④-2 1% gate (fail fast): row မှား များလွန်းရင် ချက်ချင်း ရပ်
        #     raise လုပ်တာနဲ့ အောက်က code ကို ကျော်ပြီး except DataQualityError ကို ခုန်သွား
        #     -> save_quarantine ရော load ရော မခေါ်ရသေးလို့ ဘာမှ မပြောင်း
        if len(bad) > MAX_BAD_SHARE * len(df):                  # over 1% -> stop
            raise DataQualityError(
                f"{len(bad):,} bad rows ({len(bad) / len(df):.1%}) > 1%")

        # ④-3 Row မှား ရှိမှ (len(bad) က 0 ဆိုရင် False)
        #     ဥပမာ 4 ကြောင်း ပြပြီး quarantine ထဲ သိမ်း (သူ့ transaction နဲ့ COMMIT)
        if len(bad):
            print("  example bad rows:")
            print(bad[COLUMNS[:2] + ["price", "freight_value", "dq_reason"]]
                  .head(4).to_string(index=False))
            save_quarantine(engine, bad)                         # keep evidence
                                                                 # သက်သေ သိမ်း

        # ④-4 Row ကောင်းတွေကို load (crash scenario မှာ error အတင်းဖြစ်စေ)
        load(engine, good, crash=(scenario == "crash"))

    # ⑤ Data မှားလို့ ရပ်တာ -> source file ကို ပြင်ရမယ်
    except DataQualityError as e:
        print(f"\nSTOP (bad data): {e}")
        print("Fail fast: nothing loaded, nothing quarantined. Fix the source file.")
        sys.exit(1)        # exit code 1 = fail -> Airflow မှာ အနီရောင် ပြမယ်
                           # (exit 0 ဆိုရင် အစိမ်းရောင်ဖြစ်ပြီး ပြဿနာကို ဘယ်သူမှ မသိ)

    # ⑥ Code/DB မှားလို့ ရပ်တာ -> code ကို ပြင်ရမယ်
    #    သတိ: DataQualityError က Exception ရဲ့ subclass မို့ ဒီ except ကို အောက်မှာ ထားရမယ်
    #          (အပေါ်မှာ ထားရင် error အားလုံးကို ဒီ branch က ဖမ်းသွားမယ်)
    except Exception as e:
        print(f"\nSTOP (pipeline bug): {e}")
        print("The load rolled back. The quarantine rows were committed BEFORE it.")
        # load က rollback ဖြစ်ပေမယ့် quarantine က commit ဖြစ်ပြီးသား
        # -> reconcile မှာ loaded 0 + quarantined 10 ≠ file row အရေအတွက် ပြမယ်
        reconcile(engine, len(df))
        sys.exit(1)

    # ⑦ အောင်မြင်ရင်: စာရင်း ကိုက်မကိုက် နောက်ဆုံး စစ်
    reconcile(engine, len(df))


# ဒီ file ကို တိုက်ရိုက် run မှ main() ကို ခေါ်
# (တခြား file က import လုပ်ရင်တော့ မ run)
if __name__ == "__main__":
    main()
