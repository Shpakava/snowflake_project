========
This project was generated using the Astronomer CLI.
========

# 🏦 Bank DWH: End-to-End ELT Pipeline

Проект DWH для обработки банковских транзакций с помощью Snowflake и Airflow. 
Реализован полный цикл обработки данных.

 🚀 Основные возможности
•  3-слойная архитектура: RAW (Staging) → CORE (SCD Type 1 / CDC) → DATAMART (Витрины).
•  Change Data Capture (CDC): Использована логика MERGE и QUALIFY для обработки обновлений (например, смена Email клиента).
•  Автоматизация Snowpipe: Потоковая загрузка данных из внутренних стейджей Snowflake.
•  Metadata Logging: Автоматический аудит каждой загрузки (количество вставленных/обновленных строк) через RESULT_SCAN.
•  Data Governance: Реализация Secure Views и Row-Level Security (RLS) для разграничения прав доступа.
•  BI Reporting: Интерактивный дашборд на Streamlit, встроенный в Snowflake.

 📂 Структура проекта

 🤖 Airflow DAGs (Orchestration)
Для наглядности сохранены все этапы разработки:
•  bank_etl_final — 🌟 Основной пайплайн. Автоматизирует загрузку, трансформации и аудит.
•  init_snowflake / create_tables_decorators — Начальная настройка среды и DDL.
•  initial_load / incremental_load — Тестовые сценарии загрузки.
•  transform_to_core — Логика преобразования данных.

 📜 SQL Скрипты (include/)
•  setup_snowflake.sql: Создание БД и складов.
•  create_tables.sql: DDL всех слоев (RAW, CORE, MART) и таблиц данных.
•  transform_clients_to_core.sql: CDC логика для справочника клиентов.
•  transform_accounts_to_core.sql: Трансформация счетов с привязкой суррогатных ключей.
•  transform_transactions_to_core.sql: Формирование витрины фактов транзакций.

 📜 CSV файлы (include/data/)
Файлы формата csv с исходными и обновленными данными.

 📜 SQL Скрипты (include/snowflake_features/)
•  time_travel_queries.sql: Примеры sql запросов.
•  security_and_rls.sql: Настройка Secure View и Row-Level Security.
•  init_metadata: Создание таблицы для логирования результатов загрузки.

 📸 Скриншоты (screenshots/)
Эта папка содержит визуальные подтверждения реализации ключевых моментов проекта:
•  streamlit1.png, streamlit2.png: Скриншот дашборда, реализованного с помощью Streamlit непосредственно в Snowflake.
•  snowflake_load_logs.png: Изображение таблицы BANK_DWH.METADATA.LOAD_LOGS из Snowflake, показывающее автоматическое логирование количества вставленных и обновленных строк после каждого этапа трансформации.
•  airflow_dag_success.png: Скриншот из интерфейса Apache Airflow, отображающий успешное выполнение основного пайплайна bank_etl_final.

 📊 Результаты
Проект демонстрирует систему, которая:
1. Обрабатывает файлы CSV, загружаемые в локальную папку.
2. Автоматически обновляет данные в хранилище.
3. Ведет логирование каждой транзакции данных в таблице LOAD_LOGS.