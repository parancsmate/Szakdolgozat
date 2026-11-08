from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from src.control.logger import log_staging_failure, log_staging_success
from src.staging.staging_loader import (
    check_source,
    load_csv_to_staging,
    validate_staging,
)

DATA_DIR = "/opt/airflow/data/incoming"


STAGING_CONFIGS = {
    "staging_sales": {
        "source": f"{DATA_DIR}/sales.csv",
        "table": "staging.sales",
        "fields": [
            "sales_id",
            "sales_date",
            "store_id",
            "customer_id",
            "product_id",
            "promotion_id",
            "quantity",
            "unit_price",
            "total_price",
            "payment_type",
            "snapshot_date",
        ],
    },
    "staging_stores": {
        "source": f"{DATA_DIR}/stores.csv",
        "table": "staging.stores",
        "fields": [
            "store_id",
            "store_name",
            "store_type",
            "region_id",
            "snapshot_date",
        ],
    },
    "staging_customers": {
        "source": f"{DATA_DIR}/loyalty_customers.csv",
        "table": "staging.loyalty_customers",
        "fields": [
            "customer_id",
            "first_name",
            "last_name",
            "gender",
            "birth_date",
            "region_id",
            "snapshot_date",
        ],
    },
    "staging_products": {
        "source": f"{DATA_DIR}/products.csv",
        "table": "staging.products",
        "fields": [
            "product_id",
            "product_code",
            "category",
            "unit_price",
            "is_active",
            "snapshot_date",
        ],
    },
    "staging_promotions": {
        "source": f"{DATA_DIR}/promotions.csv",
        "table": "staging.promotions",
        "fields": [
            "promotion_id",
            "product_id",
            "discount_percent",
            "promotion_name",
            "start_date",
            "end_date",
            "snapshot_date",
        ],
    },
    "staging_regions": {
        "source": f"{DATA_DIR}/regions.csv",
        "table": "staging.regions",
        "fields": [
            "region_id",
            "country",
            "city",
            "snapshot_date",
        ],
    },
}


for dag_id, config in STAGING_CONFIGS.items():

    with DAG(
        dag_id=dag_id,
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        tags=["staging"],
        params={"table_name": config["table"]},
    ) as dag:

        check = PythonOperator(
            task_id="check_source",
            python_callable=check_source,
            op_kwargs={
                "source_path": config["source"],
            },
            on_failure_callback=log_staging_failure,
        )

        load = PythonOperator(
            task_id="load_to_staging",
            python_callable=load_csv_to_staging,
            op_kwargs={
                "source_path": config["source"],
                "table_name": config["table"],
                "target_fields": config["fields"],
            },
            on_success_callback=log_staging_success,
            on_failure_callback=log_staging_failure,
        )

        validate = PythonOperator(
            task_id="validate_staging",
            python_callable=validate_staging,
            op_kwargs={
                "table_name": config["table"],
            },
            on_failure_callback=log_staging_failure,
        )

        check >> load >> validate

    globals()[dag_id] = dag