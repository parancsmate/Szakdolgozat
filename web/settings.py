import os
from pathlib import Path

DATABASE_URL = os.environ["DATABASE_URL"]

AIRFLOW_URL = os.environ["AIRFLOW_URL"].rstrip("/")
AIRFLOW_USERNAME = os.environ["AIRFLOW_USERNAME"]
AIRFLOW_PASSWORD = os.environ["AIRFLOW_PASSWORD"]

DATA_DIR = Path(os.environ["DATA_DIR"])
INCOMING_DIR = DATA_DIR / "incoming"

ETL_DAG_ID = "full_etl"
RESET_DAG_ID = "reset_demo"
CHILD_DAG_IDS = [
    "staging_products",
    "staging_customers",
    "staging_stores",
    "staging_regions",
    "staging_promotions",
    "staging_sales",
    "dbt_hst",
    "dbt_dwh",
]

LAYER_SCHEMAS = ["staging", "hst", "mapping", "dwh"]
