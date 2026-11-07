
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


DBT_DIR = "/opt/airflow/dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt"
DBT_VARS = """--vars '{"etl_run_id": "{{ (dag_run.conf or {}).get("etl_run_id", "") }}"}'"""


def dbt_command(command: str) -> str:
    return (
        f"dbt {command} "
        f"--project-dir {DBT_DIR} "
        f"--profiles-dir {DBT_PROFILES_DIR} "
        + DBT_VARS
    )


with DAG(
    dag_id="dbt_hst",
    description="HST modellek, tesztek és snapshotok futtatása",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "hst", "etl"],
) as dag:

    run_views = BashOperator(
        task_id="run_hst_views",
        bash_command=dbt_command("run --select path:models/hst --exclude hst_sales"),
    )

    test_views = BashOperator(
        task_id="test_hst_views",
        bash_command=dbt_command("test --select path:models/hst --exclude hst_sales"),
    )

    snapshot_dimensions = BashOperator(
        task_id="snapshot_hst",
        bash_command=dbt_command("snapshot --select path:snapshots"),
    )

    test_snapshots = BashOperator(
        task_id="test_snapshots",
        bash_command=dbt_command("test --select path:snapshots"),
    )

    run_sales = BashOperator(
        task_id="run_hst_sales",
        bash_command=dbt_command("run --select hst_sales"),
    )

    test_sales = BashOperator(
        task_id="test_hst_sales",
        bash_command=dbt_command("test --select hst_sales"),
    )

    run_views >> test_views >> snapshot_dimensions >> test_snapshots >> run_sales >> test_sales
