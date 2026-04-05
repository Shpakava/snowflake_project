from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import os

CONN_ID = "snowflake_conn"
LOCAL_DATA_DIR = "/usr/local/airflow/include/data"

@dag(
    dag_id="initial_load_copy_into",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bank", "stage1", "copy"]
)
def initial_load():

    @task
    def upload_to_stage(file_name):
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        file_path = f"{LOCAL_DATA_DIR}/{file_name}"
        put_sql = f"PUT file://{file_path} @BANK_DWH.RAW.INTERNAL_STAGE AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
        hook.run(put_sql)
        return file_name

    @task
    def copy_to_table(file_name, table_name):
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        copy_sql = f"""
        COPY INTO BANK_DWH.RAW.{table_name}
        FROM @BANK_DWH.RAW.INTERNAL_STAGE/{file_name}
        FILE_FORMAT = (FORMAT_NAME = 'BANK_DWH.RAW.CSV_FORMAT')
        ON_ERROR = 'CONTINUE';
        """
        hook.run(copy_sql)

    # Загрузка в Stage
    clients_file = upload_to_stage("clients.csv")
    copy_to_table(clients_file, "CLIENTS_RAW")

    accounts_file = upload_to_stage("accounts.csv")
    copy_to_table(accounts_file, "ACCOUNTS_RAW")

    trans_file = upload_to_stage("transactions.csv")
    copy_to_table(trans_file, "TRANSACTIONS_RAW")

dag_instance = initial_load()