from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import os
import pathlib
import time
import logging

# Настройки
CONN_ID = "snowflake_conn"
LOCAL_DATA_DIR = "/usr/local/airflow/include/data"
SQL_DIR = "/usr/local/airflow/include"

def get_pipe_info(file_name: str):
    fn = file_name.lower()
    if "clients" in fn:
        return {"pipe": "CLIENTS_PIPE", "raw": "BANK_DWH.RAW.CLIENTS_RAW"}
    if "accounts" in fn:
        return {"pipe": "ACCOUNTS_PIPE", "raw": "BANK_DWH.RAW.ACCOUNTS_RAW"}
    if "transactions" in fn:
        return {"pipe": "TRANSACTIONS_PIPE", "raw": "BANK_DWH.RAW.TRANSACTIONS_RAW"}
    return None

@dag(
    dag_id="final_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bank", "snowpipe", "cdc"]
)
def bank_etl_final():

    @task
    def list_data_files():
        """Сканирует папку и возвращает список имен файлов"""
        if not os.path.exists(LOCAL_DATA_DIR):
            return []
        files = [f for f in os.listdir(LOCAL_DATA_DIR) if os.path.isfile(os.path.join(LOCAL_DATA_DIR, f)) and not f.startswith('.')]
        return files

    @task
    def process_single_file(file_name: str):
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        info = get_pipe_info(file_name)
        if not info: return f"Skipped {file_name}"

        raw_table = info['raw']
        pipe_name = info['pipe']

        # 1. Текущее количество строк в таблице
        initial_count = hook.get_first(f"SELECT COUNT(*) FROM {raw_table}")[0]
        logging.info(f"Initial row count in {raw_table} is {initial_count}")

        # 2. Загрузка файла (PUT)
        local_path = os.path.join(LOCAL_DATA_DIR, file_name)
        staged_name = f"{int(time.time())}_{file_name}"
        put_sql = f"PUT file://{local_path} @BANK_DWH.RAW.INTERNAL_STAGE/{staged_name} AUTO_COMPRESS=TRUE"
        hook.run(put_sql)

        # 3. Сигнал Snowpipe (REFRESH)
        hook.run(f"ALTER PIPE BANK_DWH.RAW.{pipe_name} REFRESH")
        logging.info(f"Signal sent to {pipe_name}. Waiting for data to appear in {raw_table}...")

        # 4. Ожидание изменения Row Count
        success = False
        for attempt in range(1, 21):
            time.sleep(15)
            current_count = hook.get_first(f"SELECT COUNT(*) FROM {raw_table}")[0]
            logging.info(f"Attempt {attempt}: Current count {current_count} (was {initial_count})")
        
            if current_count > initial_count:
                logging.info(f"SUCCESS: {current_count - initial_count} rows added to {raw_table}")
                success = True
                break
            
            # Проверка ошибок в Pipe
            if attempt == 5:
                error_check = hook.get_first(f"""
                    SELECT error 
                    FROM TABLE(VALIDATE_PIPE_LOAD(
                        PIPE_NAME => 'BANK_DWH.RAW.{pipe_name}', 
                        START_TIME => DATEADD('hour', -1, CURRENT_TIMESTAMP())
                    )) LIMIT 1
                """)
                if error_check:
                    raise Exception(f"Snowpipe Error detected: {error_check[0]}")

        if not success:
            raise Exception(f"Timeout: Data from {file_name} did not reach {raw_table} in 5 minutes.")

        return f"Processed {file_name}"
    
    @task
    def run_transform(sql_filename: str):
        """Выполняет MERGE трансформацию"""
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        sql_path = pathlib.Path(f"{SQL_DIR}/{sql_filename}")
        logging.info(f"Executing SQL from file: {sql_filename}")
        hook.run(sql_path.read_text())
        return f"Transform {sql_filename} completed"

    # 1. Список файлов
    all_files = list_data_files()

    # 2. ДИНАМИЧЕСКИЙ МАППИНГ: запускаем process_single_file для каждого файла из списка
    # Метод .expand создает столько задач, сколько файлов в списке.
    processing_results = process_single_file.expand(file_name=all_files)

    # 3. Трансформации
    t_clients = run_transform("transform_clients_to_core.sql")
    t_accounts = run_transform("transform_accounts_to_core.sql")
    t_mart = run_transform("transform_transactions_to_mart.sql")

    # Очередность:
    # Завершение всех загрузок -> Клиенты -> Счета -> Март
    processing_results >> t_clients >> t_accounts >> t_mart

dag_instance = bank_etl_final()