from urllib.parse import quote

import httpx

from settings import AIRFLOW_PASSWORD, AIRFLOW_URL, AIRFLOW_USERNAME


def _request(method: str, path: str, **kwargs) -> dict:
    token = httpx.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": AIRFLOW_USERNAME, "password": AIRFLOW_PASSWORD},
    ).json()["access_token"]
    response = httpx.request(
        method,
        f"{AIRFLOW_URL}/api/v2{path}",
        headers={"Authorization": f"Bearer {token}"},
        **kwargs,
    )
    response.raise_for_status()
    return response.json()


def segment(value: str) -> str:
    return quote(value, safe="")


def list_dag_runs(dag_id: str, limit: int = 20) -> list[dict]:
    data = _request(
        "GET",
        f"/dags/{segment(dag_id)}/dagRuns",
        params={"limit": limit, "order_by": "-run_after"},
    )
    return data["dag_runs"]


def get_dag_run(dag_id: str, dag_run_id: str) -> dict:
    return _request("GET", f"/dags/{segment(dag_id)}/dagRuns/{segment(dag_run_id)}")


def trigger_dag(dag_id: str) -> dict:
    return _request(
        "POST",
        f"/dags/{segment(dag_id)}/dagRuns",
        json={"logical_date": None, "conf": {}},
    )


def list_task_instances(dag_id: str, dag_run_id: str) -> list[dict]:
    data = _request(
        "GET",
        f"/dags/{segment(dag_id)}/dagRuns/{segment(dag_run_id)}/taskInstances",
    )
    return data["task_instances"]


def get_task_log(dag_id: str, dag_run_id: str, task_id: str, try_number: int) -> list[dict]:
    data = _request(
        "GET",
        f"/dags/{segment(dag_id)}/dagRuns/{segment(dag_run_id)}"
        f"/taskInstances/{segment(task_id)}/logs/{try_number}",
        params={"full_content": "true"},
    )
    return data["content"]


def has_active_run(dag_ids: list[str]) -> bool:
    return any(
        run["state"] in {"queued", "running"}
        for dag_id in dag_ids
        for run in list_dag_runs(dag_id, limit=5)
    )
