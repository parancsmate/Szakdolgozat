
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
    dag_id="dbt_dwh",
    description="Leképezések, DWH dimenziók és ténytábla futtatása",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "dwh", "etl"],
) as dag:

    seed_mappings = BashOperator(
        task_id="seed_mappings",
        bash_command=DBT_COMMAND.format(
            command="seed"
        ),
    )

    test_seeds = BashOperator(
        task_id="test_seeds",
        bash_command=DBT_COMMAND.format(
            command="test --select path:seeds"
        ),
    )

    run_dwh = BashOperator(
        task_id="run_dwh_models",
        bash_command=DBT_COMMAND.format(
            command="run --select path:models/dwh"
        ),
    )

    test_dwh = BashOperator(
        task_id="test_dwh_models",
        bash_command=DBT_COMMAND.format(
            command="test --select path:models/dwh"
        ),
    )

    seed_mappings >> test_seeds >> run_dwh >> test_dwh
