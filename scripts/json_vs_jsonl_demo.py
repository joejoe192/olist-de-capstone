"""Week 7 demo: JSON vs JSONL in Python.
Run: python json_vs_jsonl_demo.py
"""
import json

records = [
    {"id": 1, "value": "A"},
    {"id": 2, "value": "B"},
]

# ---------- JSON: one array for the whole file ----------
# Write the whole list at once
with open("example.json", "w", encoding="utf-8") as f:
    json.dump(records, f, indent=2)

# Read the whole file at once (everything goes into memory)
with open("example.json", encoding="utf-8") as f:
    data = json.load(f)
print("JSON  ->", type(data).__name__, "with", len(data), "records")
print("JSON first value:", data[0]["value"])

# ---------- JSONL: one JSON object per line ----------
# Write one record per line
with open("example.jsonl", "w", encoding="utf-8") as f:
    for r in records:
        f.write(json.dumps(r) + "\n")

# Append a new record later - no need to rewrite the file
with open("example.jsonl", "a", encoding="utf-8") as f:
    f.write(json.dumps({"id": 3, "value": "C"}) + "\n")

# Read one line at a time (only one record in memory)
print("JSONL ->")
with open("example.jsonl", encoding="utf-8") as f:
    for line_no, line in enumerate(f, start=1):
        if not line.strip():          # skip blank lines
            continue
        row = json.loads(line)
        print(f"  line {line_no}: id={row['id']} value={row['value']}")

# ---------- Bonus: pandas reads/writes both ----------
try:
    import pandas as pd
    df = pd.read_json("example.jsonl", lines=True)
    print("pandas read JSONL:\n", df)
    df.to_json("from_pandas.jsonl", orient="records", lines=True)
except ImportError:
    print("(pandas not installed - skipping bonus)")
