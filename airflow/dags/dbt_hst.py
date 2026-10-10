
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


DBT_DIR = "/opt/airflow/dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt"

DBT_COMMAND = (
    f"dbt {{command}} "
    f"--project-dir {DBT_DIR} "
    f"--profiles-dir {DBT_PROFILES_DIR}"
)

with DAG(
    dag_id="dbt_hst",
    description="HST modellek, tesztek és snapshotok futtatása",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "hst", "etl"],
) as dag:

    run_hst = BashOperator(
        task_id="run_hst_models",
        bash_command=DBT_COMMAND.format(
            command=(
                "run --select "
                "hst_products hst_customers hst_promotions "
                "hst_stores hst_regions hst_sales"
            )
        ),
    )

    test_hst = BashOperator(
        task_id="test_hst_models",
        bash_command=DBT_COMMAND.format(
            command=(
                "test --select "
                "hst_products hst_customers hst_promotions "
                "hst_stores hst_regions hst_sales"
            )
        ),
    )

    snapshot_dimensions = BashOperator(
        task_id="snapshot_hst",
        bash_command=DBT_COMMAND.format(
            command=(
                "snapshot --select "
                "products_snapshot customers_snapshot "
                "promotions_snapshot stores_snapshot"
            )
        ),
    )

    run_hst >> test_hst >> snapshot_dimensions
