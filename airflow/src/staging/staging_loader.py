from pathlib import Path

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "retail_dwh"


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

    rows = [
        tuple(value if value != "" else None for value in row)
        for row in df.itertuples(index=False, name=None)
    ]

    columns = ", ".join(target_fields)
    placeholders = ", ".join(["%s"] * len(target_fields))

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
    hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    row_count = hook.get_first(
        f"SELECT COUNT(*) FROM {table_name};"
    )[0]

    if row_count == 0:
        raise ValueError(
            f"Staging table is empty: {table_name}"
        )
