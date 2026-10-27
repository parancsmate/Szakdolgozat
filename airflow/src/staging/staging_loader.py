from pathlib import Path

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import get_current_context

POSTGRES_CONN_ID = "retail_dwh"

TECHNICAL_FIELDS = ["load_id", "source_row"]


def check_source(source_path: str):
    path = Path(source_path)

    if not path.exists():
        raise FileNotFoundError(
            f"Source file not found: {source_path}"
        )

    if path.stat().st_size == 0:
        raise ValueError(
            f"Source file is empty: {source_path}"
        )


def load_csv_to_staging(
    source_path: str,
    table_name: str,
    target_fields: list[str],
) -> int:
    df = pd.read_csv(
        source_path,
        dtype=str,
        keep_default_na=False,
        encoding="utf-8-sig",
    )

    missing = set(target_fields) - set(df.columns)
    unexpected = set(df.columns) - set(target_fields)

    if missing or unexpected:
        raise ValueError(
            f"Header mismatch in {source_path}: "
            f"missing={sorted(missing)}, unexpected={sorted(unexpected)}"
        )

    df = df[target_fields]

    load_id = get_current_context()["run_id"]

    rows = [
        (
            *(value if value != "" else None for value in row),
            load_id,
            row_number,
        )
        for row_number, row in enumerate(
            df.itertuples(index=False, name=None),
            start=1,
        )
    ]

    all_fields = target_fields + TECHNICAL_FIELDS
    columns = ", ".join(all_fields)
    placeholders = ", ".join(["%s"] * len(all_fields))

    hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    conn = hook.get_conn()
    try:
        with conn, conn.cursor() as cursor:
            cursor.execute(f"TRUNCATE TABLE {table_name};")
            cursor.executemany(
                f"INSERT INTO {table_name} ({columns}) VALUES ({placeholders})",
                rows,
            )
    finally:
        conn.close()

    return len(rows)


def validate_staging(table_name: str):
    load_id = get_current_context()["run_id"]

    hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    row_count = hook.get_first(
        f"SELECT COUNT(*) FROM {table_name} WHERE load_id = %s;",
        parameters=(load_id,),
    )[0]

    if row_count == 0:
        raise ValueError(
            f"Staging table is empty: {table_name}"
        )
