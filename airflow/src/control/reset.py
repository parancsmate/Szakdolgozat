from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql

POSTGRES_CONN_ID = "retail_dwh"
INCOMING_DIR = Path("/opt/airflow/data/incoming")


def reset_database():
    conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
    try:
        with conn, conn.cursor() as cursor:
            cursor.execute(
                "SELECT schemaname, tablename FROM pg_tables "
                "WHERE schemaname IN ('staging', 'hst', 'dwh') "
                "ORDER BY schemaname, tablename;"
            )
            for schema, table in cursor.fetchall():
                statement = "TRUNCATE TABLE {}.{};" if schema == "staging" else "DROP TABLE {}.{};"
                cursor.execute(
                    sql.SQL(statement).format(sql.Identifier(schema), sql.Identifier(table))
                )
            cursor.execute("TRUNCATE TABLE control.etl_steps, control.etl_runs;")
    finally:
        conn.close()


def clear_incoming():
    for path in INCOMING_DIR.glob("*.csv"):
        path.unlink()
