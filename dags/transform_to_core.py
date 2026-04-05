from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import pathlib

CONN_ID = "snowflake_conn"
SQL_DIR = "/usr/local/airflow/include"

@dag(
    dag_id="transform_all_to_core_and_mart",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bank", "core", "mart", "transform"]
)
def transform_all_dag():

    @task
    def run_sql_transform(sql_filename):
        sql_file = f"{SQL_DIR}/{sql_filename}"
        sql_path = pathlib.Path(sql_file)
        if not sql_path.exists():
            raise FileNotFoundError(f"SQL file not found: {sql_file}")
        
        sql_commands = sql_path.read_text()
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        hook.run(sql_commands)

        # Проверка количества записей в целевой таблице
        table_name_map = {
            "transform_clients_to_core.sql": "CORE.DIM_CLIENTS",
            "transform_accounts_to_core.sql": "CORE.DIM_ACCOUNTS",
            "transform_transactions_to_mart.sql": "DATAMART.FACT_TRANSACTIONS"
        }
        target_table = table_name_map.get(sql_filename, "unknown_table")
        
        if target_table != "unknown_table":
            count_result = hook.get_first(f"SELECT COUNT(*) FROM BANK_DWH.{target_table};")
            print(f"Total records in BANK_DWH.{target_table}: {count_result[0]}")
        else:
            print(f"Could not determine target table for logging row count from {sql_filename}")

    # Определение задач
    transform_clients = run_sql_transform("transform_clients_to_core.sql")
    transform_accounts = run_sql_transform("transform_accounts_to_core.sql")
    transform_transactions = run_sql_transform("transform_transactions_to_mart.sql")

    # Порядок выполнения
    # Трансформацию клиентов и счетов (выполняется параллельно)
    # Транзакцию выполняется после того, как счета (DIM_ACCOUNTS) будут заполнены
    [transform_clients, transform_accounts] >> transform_transactions

dag_instance = transform_all_dag()