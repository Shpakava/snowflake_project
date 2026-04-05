from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import pathlib

CONN_ID = "snowflake_conn"
LOCAL_DATA_DIR = "/usr/local/airflow/include/data"
SQL_DIR = "/usr/local/airflow/include"

FILES_TO_LOAD = {
    "clients_update.csv": "CLIENTS_RAW",
    "accounts_new.csv": "ACCOUNTS_RAW",
    "transactions_new.csv": "TRANSACTIONS_RAW"
}

@dag(
    dag_id="bank_etl_final",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bank", "final"]
)
def bank_etl():

    @task
    def upload_to_raw(file_info):
        file_name, table_name = file_info
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        hook.run(f"PUT file://{LOCAL_DATA_DIR}/{file_name} @BANK_DWH.RAW.INTERNAL_STAGE AUTO_COMPRESS=TRUE OVERWRITE=TRUE")
        hook.run(f"COPY INTO BANK_DWH.RAW.{table_name} FROM @BANK_DWH.RAW.INTERNAL_STAGE/{file_name} FILE_FORMAT = (FORMAT_NAME = 'BANK_DWH.RAW.CSV_FORMAT') ON_ERROR = 'CONTINUE'")

    @task
    def run_transform(sql_file, target_table):
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        sql = pathlib.Path(f"{SQL_DIR}/{sql_file}").read_text()
        hook.run(sql)
        print(f"Updated {target_table}")

    # Порядок выполнения
    load_tasks = []
    for f, t in FILES_TO_LOAD.items():
        load_tasks.append(upload_to_raw((f, t)))

    t_clients = run_transform("transform_clients_to_core.sql", "CORE.DIM_CLIENTS")
    t_accounts = run_transform("transform_accounts_to_core.sql", "CORE.DIM_ACCOUNTS")
    t_trans = run_transform("transform_transactions_to_mart.sql", "DATAMART.FACT_TRANSACTIONS")

    # Последовательность: файлы -> клиенты -> счета -> транзакции
    load_tasks >> t_clients >> t_accounts >> t_trans

dag_instance = bank_etl()