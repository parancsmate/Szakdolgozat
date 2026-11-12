import csv
import re
import shutil
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

import airflow_client
from settings import CHILD_DAG_IDS, DATA_DIR, DATABASE_URL, ETL_DAG_ID, INCOMING_DIR, LAYER_SCHEMAS, RESET_DAG_ID

ANSI_PATTERN = re.compile(r"\x1b\[[0-9;]*m")

UNKNOWN_ATTRIBUTES = [
    ("dim_customers", "customer_key", ["gender", "city", "age_group"]),
    ("dim_products", "product_key", ["category", "price_band"]),
    ("dim_promotions", "promotion_key", ["discount_band"]),
    ("dim_stores", "store_key", ["store_type", "city", "country"]),
    ("fact_sales", "sales_key", ["payment_type"]),
]


def fetch_all(query, params=None) -> list[dict]:
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        with conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()


def batch_folders() -> list[Path]:
    return sorted(folder for folder in DATA_DIR.glob("batch_*") if folder.is_dir())


def describe(folder: Path) -> dict:
    files = sorted(path.name for path in folder.glob("*.csv"))
    snapshot_date = None
    if files:
        with open(folder / files[0], encoding="utf-8-sig", newline="") as file:
            snapshot_date = next(csv.DictReader(file))["snapshot_date"]
    return {"files": files, "snapshot_date": snapshot_date}


def deliver(folder: Path) -> None:
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    for path in INCOMING_DIR.glob("*.csv"):
        path.unlink()
    for path in folder.glob("*.csv"):
        shutil.copy2(path, INCOMING_DIR / path.name)


def is_busy() -> bool:
    return airflow_client.has_active_run([ETL_DAG_ID, RESET_DAG_ID])


def run_row(run: dict) -> dict:
    return {
        "run_id": run["dag_run_id"],
        "state": run["state"],
        "start_date": run["start_date"],
        "end_date": run["end_date"],
    }


def list_runs(limit: int) -> list[dict]:
    runs = airflow_client.list_dag_runs(ETL_DAG_ID, limit=limit)
    rows = fetch_all(
        """
        SELECT
            r.run_id,
            r.status,
            COUNT(s.step_id) AS steps_total,
            COUNT(*) FILTER (WHERE s.status IN ('error', 'fail')) AS steps_failed
        FROM control.etl_runs r
        LEFT JOIN control.etl_steps s
            ON r.run_id = s.run_id
        WHERE r.run_id = ANY(%s)
        GROUP BY r.run_id, r.status
        """,
        ([run["dag_run_id"] for run in runs],),
    )
    summaries = {row["run_id"]: row for row in rows}
    result = []
    for run in runs:
        summary = summaries.get(run["dag_run_id"], {})
        result.append({
            **run_row(run),
            "control_status": summary.get("status"),
            "steps_total": summary.get("steps_total"),
            "steps_failed": summary.get("steps_failed"),
        })
    return result


def find_child_run(dag_id: str, run_id: str) -> dict | None:
    return next(
        (
            run
            for run in airflow_client.list_dag_runs(dag_id, limit=50)
            if run["conf"].get("etl_run_id") == run_id
        ),
        None,
    )


def run_details(run_id: str) -> tuple[list[dict], list[dict]]:
    dags = []
    tasks = []
    for dag_id in [ETL_DAG_ID, *CHILD_DAG_IDS]:
        if dag_id == ETL_DAG_ID:
            run = airflow_client.get_dag_run(ETL_DAG_ID, run_id)
        else:
            run = find_child_run(dag_id, run_id)
        dags.append({
            "dag_id": dag_id,
            "state": run["state"] if run else None,
            "start_date": run["start_date"] if run else None,
            "end_date": run["end_date"] if run else None,
        })
        if run:
            tasks += [
                {
                    "dag_id": dag_id,
                    "task_id": task["task_id"],
                    "state": task["state"],
                    "try_number": task["try_number"],
                    "start_date": task["start_date"],
                    "end_date": task["end_date"],
                    "duration": task["duration"],
                    "dag_run_id": run["dag_run_id"],
                }
                for task in airflow_client.list_task_instances(dag_id, run["dag_run_id"])
            ]
    return dags, tasks


def run_steps(run_id: str) -> list[dict]:
    return fetch_all(
        """
        SELECT layer, step_type, step_name, status, rows_affected, started_at, finished_at, message
        FROM control.etl_steps
        WHERE run_id = %s
        ORDER BY step_id
        """,
        (run_id,)
    )


def task_log(dag_id: str, dag_run_id: str, task_id: str, try_number: int) -> str:
    lines = []
    for entry in airflow_client.get_task_log(dag_id, dag_run_id, task_id, try_number):
        if entry["event"].startswith("::"):
            continue
        event = entry["event"]
        for error in entry.get("error_detail") or []:
            event += f"\n{error['exc_type']}: {error['exc_value']}"
        lines.append(f"{entry['timestamp'][11:19]} {entry['level'].upper():8} {ANSI_PATTERN.sub('', event)}")
    return "\n".join(lines)


def layer_tables() -> list[dict]:
    tables = fetch_all(
        """
        SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_schema = ANY(%s)
        ORDER BY table_schema, table_name
        """,
        (LAYER_SCHEMAS,),
    )
    count_query = sql.SQL(" UNION ALL ").join(
        sql.SQL("SELECT {} AS table_schema, {} AS table_name, COUNT(*) AS row_count FROM {}.{}").format(
            sql.Literal(table["table_schema"]),
            sql.Literal(table["table_name"]),
            sql.Identifier(table["table_schema"]),
            sql.Identifier(table["table_name"]),
        )
        for table in tables
    )
    counts = {
        (row["table_schema"], row["table_name"]): row["row_count"]
        for row in fetch_all(count_query)
    }
    return [
        {
            "schema": table["table_schema"],
            "table": table["table_name"],
            "type": "view" if table["table_type"] == "VIEW" else "table",
            "rows": counts[(table["table_schema"], table["table_name"])],
        }
        for table in tables
    ]


def table_rows(schema: str, table: str) -> list[dict]:
    return fetch_all(
        sql.SQL("SELECT * FROM {}.{} ORDER BY 1").format(sql.Identifier(schema), sql.Identifier(table))
    )


def dwh_loaded() -> bool:
    return fetch_all("SELECT to_regclass('dwh.fact_sales') IS NOT NULL AS loaded")[0]["loaded"]


def sales_reconciliation() -> dict:
    return fetch_all(
        """
        SELECT
            (SELECT COUNT(*) FROM hst.sales) AS hst_sales,
            (SELECT COUNT(*) FROM dwh.fact_sales) AS fact_sales,
            (SELECT COUNT(*) FROM dwh.rejected_sales) AS rejected_sales
        """
    )[0]


def rejected_by_reason() -> list[dict]:
    return fetch_all(
        """
        SELECT reject_reason, COUNT(*) AS rows
        FROM dwh.rejected_sales
        GROUP BY reject_reason
        ORDER BY rows DESC
        """
    )


def unknown_keys() -> list[dict]:
    return fetch_all(
        """
        SELECT 'store' AS dimension,
            COUNT(*) FILTER (WHERE store_key = -1) AS unknown,
            COUNT(*) FILTER (WHERE store_key = -2) AS not_applicable
        FROM dwh.fact_sales
        UNION ALL
        SELECT 'customer',
            COUNT(*) FILTER (WHERE customer_key = -1),
            COUNT(*) FILTER (WHERE customer_key = -2)
        FROM dwh.fact_sales
        UNION ALL
        SELECT 'product',
            COUNT(*) FILTER (WHERE product_key = -1),
            COUNT(*) FILTER (WHERE product_key = -2)
        FROM dwh.fact_sales
        UNION ALL
        SELECT 'promotion',
            COUNT(*) FILTER (WHERE promotion_key = -1),
            COUNT(*) FILTER (WHERE promotion_key = -2)
        FROM dwh.fact_sales
        """
    )


def unknown_attributes() -> list[dict]:
    return fetch_all(
        sql.SQL(" UNION ALL ").join(
            sql.SQL(
                "SELECT {} AS table_name, {} AS attribute, "
                "COUNT(*) FILTER (WHERE {} = 'Ismeretlen') AS unknown, COUNT(*) AS total "
                "FROM dwh.{} WHERE {} > 0"
            ).format(
                sql.Literal(table),
                sql.Literal(column),
                sql.Identifier(column),
                sql.Identifier(table),
                sql.Identifier(key),
            )
            for table, key, columns in UNKNOWN_ATTRIBUTES
            for column in columns
        )
    )


def latest_tests() -> list[dict]:
    return fetch_all(
        """
        SELECT run_id, layer, step_name, status, rows_affected AS failures, message
        FROM control.etl_steps
        WHERE step_type = 'test'
            AND run_id = (SELECT run_id FROM control.etl_runs ORDER BY started_at DESC LIMIT 1)
        ORDER BY status = 'pass', layer, step_name
        """
    )
