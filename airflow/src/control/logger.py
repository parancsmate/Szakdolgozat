from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "retail_dwh"

STAGING_STEP_TYPES = {
    "check_source": "check",
    "load_to_staging": "load",
    "validate_staging": "validate",
}


def start_run(run_id: str):
    PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).run(
        "INSERT INTO control.etl_runs (run_id, started_at, status) "
        "VALUES (%s, now(), 'running');",
        parameters=(run_id,),
    )


def finish_run(run_id: str, status: str):
    PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).run(
        "UPDATE control.etl_runs SET finished_at = now(), status = %s "
        "WHERE run_id = %s;",
        parameters=(status, run_id),
    )


def log_step(
    run_id: str,
    layer: str,
    step_type: str,
    step_name: str,
    status: str,
    rows_affected,
    started_at,
    message,
):
    PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).run(
        "INSERT INTO control.etl_steps "
        "(run_id, layer, step_type, step_name, status, rows_affected, started_at, finished_at, message) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, now(), %s);",
        parameters=(run_id, layer, step_type, step_name, status, rows_affected, started_at, message),
    )


def etl_run_id(context) -> str | None:
    return (context["dag_run"].conf or {}).get("etl_run_id")


def log_staging_success(context):
    run_id = etl_run_id(context)
    if not run_id:
        return

    ti = context["ti"]
    log_step(
        run_id,
        "staging",
        STAGING_STEP_TYPES[ti.task_id],
        context["params"]["table_name"],
        "success",
        ti.xcom_pull(task_ids=ti.task_id),
        ti.start_date,
        None,
    )


def log_staging_failure(context):
    run_id = etl_run_id(context)
    if not run_id:
        return

    ti = context["ti"]
    log_step(
        run_id,
        "staging",
        STAGING_STEP_TYPES[ti.task_id],
        context["params"]["table_name"],
        "error",
        None,
        ti.start_date,
        str(context.get("exception")),
    )
