import csv
import os
import shutil
import time
from pathlib import Path
from urllib.parse import quote

import httpx
import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = ROOT / "web"
DATA_DIR = Path(os.environ.get("TEST_DATA_DIR", ROOT / "Source_Generator" / "data"))
INCOMING_DIR = DATA_DIR / "incoming"

ADMIN_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/retail_dwh"
)
READER_DATABASE_URL = os.environ.get(
    "TEST_READER_DATABASE_URL", "postgresql://web_reader:web_reader@localhost:5432/retail_dwh"
)
AIRFLOW_URL = os.environ.get("TEST_AIRFLOW_URL", "http://localhost:8080").rstrip("/")
AIRFLOW_USERNAME = os.environ.get("TEST_AIRFLOW_USERNAME", "admin")
AIRFLOW_PASSWORD = os.environ.get("TEST_AIRFLOW_PASSWORD", "admin")

ETL_DAG_ID = "full_etl"
RESET_DAG_ID = "reset_demo"
RUN_TIMEOUT_SECONDS = 900
POLL_SECONDS = 5

EXPECTED_NEW_VERSIONS = {
    "hst.products": 46,
    "hst.customers": 445,
}


def query(statement, params=None) -> list[tuple]:
    with psycopg.connect(ADMIN_DATABASE_URL, autocommit=True) as conn:
        return conn.execute(statement, params).fetchall()


def scalar(statement, params=None):
    return query(statement, params)[0][0]


def table_exists(name: str) -> bool:
    return scalar("SELECT to_regclass(%s) IS NOT NULL", (name,))


def row_count(name: str) -> int:
    schema, table = name.split(".")
    return scalar(sql.SQL("SELECT COUNT(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table)))


def tables_in(schema: str) -> list[str]:
    rows = query("SELECT tablename FROM pg_tables WHERE schemaname = %s ORDER BY tablename", (schema,))
    return [row[0] for row in rows]


def layer_counts() -> dict[str, int]:
    return {f"{schema}.{table}": row_count(f"{schema}.{table}") for schema in ("hst", "dwh") for table in tables_in(schema)}


def run_status(run_id: str) -> str | None:
    rows = query("SELECT status FROM control.etl_runs WHERE run_id = %s", (run_id,))
    return rows[0][0] if rows else None


def failed_steps(run_id: str) -> list[tuple]:
    return query(
        "SELECT layer, step_type, step_name, status, COALESCE(message, '') "
        "FROM control.etl_steps "
        "WHERE run_id = %s AND status NOT IN ('success', 'pass') "
        "ORDER BY step_id",
        (run_id,),
    )


def _api(method: str, path: str, **kwargs) -> dict:
    token = httpx.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": AIRFLOW_USERNAME, "password": AIRFLOW_PASSWORD},
        timeout=30,
    ).json()["access_token"]
    response = httpx.request(
        method,
        f"{AIRFLOW_URL}/api/v2{path}",
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
        **kwargs,
    )
    response.raise_for_status()
    return response.json()


def trigger(dag_id: str) -> str:
    run = _api("POST", f"/dags/{dag_id}/dagRuns", json={"logical_date": None, "conf": {}})
    return run["dag_run_id"]


def dag_run_state(dag_id: str, run_id: str) -> str:
    return _api("GET", f"/dags/{dag_id}/dagRuns/{quote(run_id, safe='')}")["state"]


def wait_for(dag_id: str, run_id: str) -> str:
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        state = dag_run_state(dag_id, run_id)
        if state in ("success", "failed"):
            return state
        time.sleep(POLL_SECONDS)
    raise TimeoutError(f"{dag_id} {run_id} did not finish in {RUN_TIMEOUT_SECONDS} seconds")


def run_dag(dag_id: str) -> tuple[str, str]:
    run_id = trigger(dag_id)
    return run_id, wait_for(dag_id, run_id)


def is_busy() -> bool:
    return any(
        run["state"] in ("queued", "running")
        for dag_id in (ETL_DAG_ID, RESET_DAG_ID)
        for run in _api("GET", f"/dags/{dag_id}/dagRuns", params={"limit": 5, "order_by": "-run_after"})["dag_runs"]
    )


def clear_incoming() -> None:
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    for path in INCOMING_DIR.glob("*.csv"):
        path.unlink()


def deliver(batch: str) -> None:
    clear_incoming()
    for path in (DATA_DIR / batch).glob("*.csv"):
        shutil.copy2(path, INCOMING_DIR / path.name)


def batch_folders() -> list[Path]:
    return sorted(folder for folder in DATA_DIR.glob("batch_*") if folder.is_dir())


def read_incoming(file_name: str) -> str:
    return (INCOMING_DIR / file_name).read_text(encoding="utf-8-sig")


def write_incoming(file_name: str, text: str) -> None:
    (INCOMING_DIR / file_name).write_text(text, encoding="utf-8-sig")


def unique_values(batch: str, file_name: str, column: str) -> set[str]:
    with open(DATA_DIR / batch / file_name, encoding="utf-8-sig", newline="") as file:
        return {row[column] for row in csv.DictReader(file) if row[column]}


def snapshot_date(batch: str) -> str:
    dates = unique_values(batch, "sales.csv", "snapshot_date")
    if len(dates) != 1:
        raise ValueError(f"{batch} has {len(dates)} snapshot dates")
    return dates.pop()
