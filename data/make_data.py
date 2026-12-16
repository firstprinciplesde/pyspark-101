"""Generate the messy demo dataset for PySpark 101, deterministically (seed 101).

Writes into the folder given as the first argument (default: ./out):
  orders.csv        about 100k rows, mixed date formats, mixed-case status, NULL spellings,
                    duplicate rows, quoted commas and line breaks inside fields
  events.json       JSON Lines, nested user and device structs, an items array, a properties map
  events_multi.json one multi-line JSON array (to show multiLine)
  customers.parquet lookup table with a few duplicate ids (needs pandas + pyarrow)
  app.log           plain text lines
  skewed_orders.csv one hot key (about 60% of rows) for the skew chapter
All data is invented. No client data.
"""
import csv, json, random, sys, os
from datetime import date, datetime, timedelta

SEED = 101
N_ORDERS = 100_000
N_CUSTOMERS = 2_000
OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
os.makedirs(OUT, exist_ok=True)
rnd = random.Random(SEED)

STATUSES = ["shipped", "Shipped", "SHIPPED", "pending", "Pending", "cancelled", "returned", "ship ped"]
NULLS = ["", "NULL", "N/A", "null"]
CITIES = ["Montreal", "Toronto", "Vancouver", "Calgary", "Ottawa", "Quebec City"]
NOTES = ["", "", "", "gift, wrap it", 'said "call first"', "left at door\nring twice", "fragile"]

def fmt_date(d):
    k = rnd.random()
    if k < 0.70: return d.strftime("%Y-%m-%d")
    if k < 0.85: return d.strftime("%d/%m/%Y")
    if k < 0.95: return d.strftime("%b %d, %Y")
    return rnd.choice(NULLS)

def amount():
    k = rnd.random()
    if k < 0.03: return rnd.choice(NULLS)
    if k < 0.05: return "abc"           # a bad number
    return f"{rnd.uniform(3, 900):.2f}"

start = date(2025, 1, 1)
rows = []
for i in range(1, N_ORDERS + 1):
    d = start + timedelta(days=rnd.randrange(0, 365))
    rows.append([i, rnd.randrange(1, N_CUSTOMERS + 1), fmt_date(d), amount(),
                 rnd.choice(STATUSES), rnd.choice(CITIES), rnd.choice(NOTES)])
# duplicates: re-emit 1,000 existing rows (same order_id, same data)
rows += [list(rnd.choice(rows)) for _ in range(1_000)]
rnd.shuffle(rows)
with open(f"{OUT}/orders.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
    w.writerow(["order_id", "customer_id", "order_date", "amount", "status", "city", "note"])
    w.writerows(rows)

# skewed orders: customer 1 owns about 60% of the rows
with open(f"{OUT}/skewed_orders.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "customer_id", "amount"])
    for i in range(1, 200_001):
        cid = 1 if rnd.random() < 0.6 else rnd.randrange(2, N_CUSTOMERS + 1)
        w.writerow([i, cid, f"{rnd.uniform(3, 900):.2f}"])

# events: nested JSON Lines
def event(i):
    n_items = rnd.randrange(0, 4)
    return {
        "event_id": i,
        "ts": (datetime(2025, 1, 1) + timedelta(seconds=rnd.randrange(0, 365 * 86400))).isoformat(),
        "user": {"id": rnd.randrange(1, N_CUSTOMERS + 1), "country": rnd.choice(["CA", "US", "FR"])},
        "device": {"os": rnd.choice(["ios", "android", "web"]), "version": f"{rnd.randrange(1, 5)}.{rnd.randrange(0, 9)}"},
        "items": [{"sku": f"SKU{rnd.randrange(1, 300):03d}", "qty": rnd.randrange(1, 5)} for _ in range(n_items)],
        "properties": {"campaign": rnd.choice(["spring", "summer", "none"]), "ab": rnd.choice(["a", "b"])},
    }
with open(f"{OUT}/events.json", "w", encoding="utf-8") as f:
    for i in range(1, 20_001):
        e = event(i)
        if rnd.random() < 0.002: e["user"] = None            # missing struct
        f.write(json.dumps(e) + "\n")
with open(f"{OUT}/events_multi.json", "w", encoding="utf-8") as f:
    json.dump([event(i) for i in range(1, 51)], f, indent=2)

# app.log
with open(f"{OUT}/app.log", "w", encoding="utf-8") as f:
    for i in range(5_000):
        t = datetime(2025, 3, 1) + timedelta(seconds=i * 7)
        lvl = rnd.choices(["INFO", "WARN", "ERROR"], [80, 15, 5])[0]
        f.write(f"{t.isoformat()} {lvl} job={rnd.randrange(1, 40)} msg=\"step {rnd.randrange(1, 9)} done\"\n")

# customers.parquet (a few duplicate ids on purpose)
try:
    import pandas as pd
    cust = [{"customer_id": c, "name": f"Customer {c}", "segment": rnd.choice(["retail", "business", "vip"]),
             "signup_date": (date(2020, 1, 1) + timedelta(days=rnd.randrange(0, 1800)))}
            for c in range(1, N_CUSTOMERS + 1)]
    cust += [dict(rnd.choice(cust)) for _ in range(20)]
    pd.DataFrame(cust).to_parquet(f"{OUT}/customers.parquet", index=False)
except ImportError:
    print("pandas/pyarrow not installed: skipped customers.parquet")
print("wrote", sorted(os.listdir(OUT)))
