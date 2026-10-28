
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
            command="run --select path:models/hst"
        ),
    )

    test_hst = BashOperator(
        task_id="test_hst_models",
        bash_command=DBT_COMMAND.format(
            command="test --select path:models/hst"
        ),
    )

    snapshot_dimensions = BashOperator(
        task_id="snapshot_hst",
        bash_command=DBT_COMMAND.format(
            command="snapshot --select path:snapshots"
        ),
    )

    test_snapshots = BashOperator(
        task_id="test_snapshots",
        bash_command=DBT_COMMAND.format(
            command="test --select path:snapshots"
        ),
    )

    run_hst >> test_hst >> snapshot_dimensions >> test_snapshots
