from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import pathlib

SQL_FILE = "/usr/local/airflow/include/create_tables.sql"
SNOWFLAKE_CONN_ID = "snowflake_conn"

@dag(
    dag_id="create_snowflake_tables_decorators",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["snowflake", "setup"]
  )
def create_tables():

    @task()
    def run_ddl():
        p = pathlib.Path(SQL_FILE)
        if not p.exists():
            raise FileNotFoundError(f"SQL file not found: {SQL_FILE}")
        sql = p.read_text()
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        hook.run(sql)

    run_ddl()

dag = create_tables()