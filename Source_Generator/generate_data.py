from pathlib import Path
import runpy

import pandas as pd

base_path = Path(__file__).parent
data_path= base_path / "data"

data_path.mkdir(exist_ok=True)

generators=[
    "regions_generator",
    "products_generator",
    "promotions_generator",
    "stores_generator",
    "customers_generator",
    "sales_generator"
]
for generator in generators:
    print(f"Running {generator}")
    runpy.run_path(base_path/"data_generator"/f"{generator}.py")

generators=[
    "sales_error",
    "products_error",
    "promotions_error",
    "stores_error",
    "customers_error"
]
for generator in generators:
    print(f"Running {generator}")
    runpy.run_path(base_path/"error_generator"/f"{generator}.py")


batch1 = data_path / "batch_1"
batch1.mkdir(exist_ok=True)
for name in ["regions", "products", "promotions", "stores", "loyalty_customers", "sales"]:
    (batch1 / f"{name}.csv").write_bytes((data_path / f"{name}.csv").read_bytes())

print("Running batch2_generator")
runpy.run_path(base_path / "batch2_generator.py")


for batch, snapshot_date in [("batch_1", "2026-01-01"), ("batch_2", "2027-01-01")]:
    for path in (data_path / batch).glob("*.csv"):
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
        df["snapshot_date"] = snapshot_date
        df.to_csv(path, index=False, encoding="utf-8-sig")