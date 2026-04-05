from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import pathlib

SQL_FILE = "/usr/local/airflow/include/setup_snowflake.sql"
SNOWFLAKE_CONN_ID = "snowflake_conn"

default_args = {
    "owner": "you",
}

@dag(
    dag_id="init_snowflake_dwh_decorators",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["setup", "snowflake"],
)
def init_snowflake():

    @task()
    def run_setup_sql():
        sql_path = pathlib.Path(SQL_FILE)
        if not sql_path.exists():
            raise FileNotFoundError(f"SQL file not found: {SQL_FILE}")
        sql = sql_path.read_text()
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        hook.run(sql)

    run_setup_sql()

dag = init_snowflake()