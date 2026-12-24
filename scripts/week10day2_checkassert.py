import pandas as pd

df = pd.DataFrame({"price": [59.9, None, 10.0]})   # one missing price

assert df["price"].notna().all(), "null prices"
print("Loaded into Postgres!")
#assert ဆိုတာ Python မှာ "ဒီအချက် မှန်ရမယ်၊ မမှန်ရင် ရပ်" လို့ ပြောတဲ့ statement ပါ။
#"assert ကို python -O နဲ့ run ရင် Python က ဖျက်ပစ်လို့ check မရှိတော့ဘဲ data မှား ဝင်သွားတယ်။ 
# Pipeline မှာ if … raise ကို သုံးပါ၊ အမြဲ run ပြီး ဘယ် check က ဘယ်နှစ်ကြောင်း မှားလဲ ပြောပြတယ်။ 
# DataQualityError ကိုယ်ပိုင် class သုံးရင် 'data မှားလို့ ရပ်တာလား၊ code bug ကြောင့် ရပ်တာလား' ခွဲခြားနိုင်တယ်။
#  assert ကတော့ pytest ထဲမှာ သုံးဖို့ပါ။"
#python -O week10\ day2.py---O means "optimise". Some servers and Docker images run Python this way, so the person who writes the code may never know.