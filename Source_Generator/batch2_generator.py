from pathlib import Path
import numpy as np
import pandas as pd
from generator_config import SEED, NUM_SALES, NUM_STORES, NUM_CUSTOMERS, NUM_REGIONS

rng = np.random.default_rng(SEED + 1)
base = Path(__file__).parent / "data"
b1, b2 = base / "batch_1", base / "batch_2"
b2.mkdir(parents=True, exist_ok=True)

STORE_TYPES = ["Szupermarket", "Hipermarket", "Diszkont", "Kisbolt"]
PAYMENT_TYPES = ["Készpénz", "Bankkártya", "Utalvány"]
TRUE_VALUES = ["true", "yes", "1", "igen"]


def read(name):
    return pd.read_csv(b1 / name, dtype=str, keep_default_na=False)


def save(df, name):
    df.to_csv(b2 / name, index=False, encoding="utf-8-sig")


def pick(ids, rate):
    """Kulcsok véletlen részhalmaza (egyedi kulcsok, a duplikált sorok együtt változnak)."""
    ids = sorted(set(ids))
    return {i for i in ids if rng.random() < rate}




for name in ["regions.csv", "promotions.csv"]:
    (b2 / name).write_bytes((b1 / name).read_bytes())


#products
products = read("products.csv")
price = pd.to_numeric(products["unit_price"], errors="coerce")
valid = products[price > 0].drop_duplicates("product_id").set_index("product_id")["unit_price"].astype(float)

changed = pick(valid.index, 0.10)
new_price = {pid: int(round(valid[pid] * rng.uniform(1.1, 1.3))) for pid in sorted(changed)}
m = products["product_id"].isin(changed)
products.loc[m, "unit_price"] = products.loc[m, "product_id"].map(new_price).astype(str)

active = products["is_active"].str.lower().isin(TRUE_VALUES)
deact = pick(products.loc[active, "product_id"], 0.03)
products.loc[products["product_id"].isin(deact), "is_active"] = "False"
save(products, "products.csv")


#customers
customers = read("loyalty_customers.csv")
reg = pd.to_numeric(customers["region_id"], errors="coerce")
ok = customers[(reg >= 1) & (reg <= NUM_REGIONS)].set_index("customer_id")["region_id"].astype(float).astype(int)

moved = pick(ok.index, 0.08)
new_reg = {}
for cid in sorted(moved):
    r = int(rng.integers(1, NUM_REGIONS + 1))
    new_reg[cid] = r % NUM_REGIONS + 1 if r == ok[cid] else r
m = customers["customer_id"].isin(moved)
customers.loc[m, "region_id"] = customers.loc[m, "customer_id"].map(new_reg).astype(str)
save(customers, "loyalty_customers.csv")


#stores
stores = read("stores.csv")
ok = stores[stores["store_type"].isin(STORE_TYPES)].set_index("store_id")["store_type"]

changed = pick(ok.index, 0.15)
new_type = {sid: rng.choice([t for t in STORE_TYPES if t != ok[sid]]) for sid in sorted(changed)}
m = stores["store_id"].isin(changed)
stores.loc[m, "store_type"] = stores.loc[m, "store_id"].map(new_type)
save(stores, "stores.csv")


#sales
sales = read("sales.csv")
next_id = int(pd.to_numeric(sales["sales_id"], errors="coerce").max()) + 1
n = NUM_SALES // 2

price = pd.to_numeric(products["unit_price"], errors="coerce")
is_active = products["is_active"].str.lower().isin(TRUE_VALUES)
prices = (products[(price > 0) & is_active]
          .drop_duplicates("product_id")
          .set_index("product_id")["unit_price"].astype(float).astype(int))

pid = rng.choice(prices.index.to_numpy(), size=n)
qty = rng.integers(1, 10, size=n)
unit = prices.loc[pid].to_numpy()
dates = pd.Timestamp("2027-01-01") + pd.to_timedelta(rng.integers(0, 181, size=n), unit="D")

new_sales = pd.DataFrame({
    "sales_id": np.arange(next_id, next_id + n),
    "sales_date": dates.strftime("%Y-%m-%d"),
    "store_id": rng.integers(1, NUM_STORES + 1, size=n),
    "customer_id": rng.integers(1, NUM_CUSTOMERS + 1, size=n),
    "product_id": pid,
    "promotion_id": "",
    "quantity": qty,
    "unit_price": unit,
    "total_price": unit * qty,
    "payment_type": rng.choice(PAYMENT_TYPES, size=n),
}).astype(str)
new_sales.loc[rng.random(n) < 0.3, "customer_id"] = ""
save(new_sales, "sales.csv")
