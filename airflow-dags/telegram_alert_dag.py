"""
Учебный ETL-пайплайн с уведомлением о падении в Telegram.

Задание выполнено в рамках практикума «Apache Airflow для аналитика» (Stepik):
курсы валют из REST API -> ClickHouse, доступы через Airflow Connections,
пути и параметры через Airflow Variables, алерт в Telegram при ошибке.

Пайплайн:
    extract_data -> transform_data -> create_table -> upload_to_clickhouse
    при падении любой задачи срабатывает on_failure_callback -> Telegram

Что изменено относительно учебной версии в Colab:
  * подключения и переменные читаются внутри задач, а не при парсинге DAG;
  * пути к файлам передаются между задачами через XCom;
  * клиент ClickHouse создаётся внутри задачи и закрывается после загрузки;
  * таблица создаётся с той схемой, в которую идёт вставка;
  * загрузка идемпотентна: срез за дату удаляется перед вставкой;
  * chat_id и имя connection вынесены в Variable, в коде их нет;
  * файлы пишутся во временный каталог с датой в имени;
  * добавлены retries, timeout и проверка HTTP-ответа.

Секреты и настройки хранятся в Airflow:
    Connection clickhouse_default -- host, login, password, schema
    Connection exchange_rate      -- host (base URL), password (access_key)
    Connection telegram_default   -- токен бота
    Variable   exchange_rate      -- JSON с параметрами, включая telegram_chat_id
"""

import json
import os
import tempfile
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.telegram.hooks.telegram import TelegramHook
from clickhouse_driver import Client

TABLE_NAME = "currency_data_usd"
SOURCE_CURRENCY = "USD"

DEFAULT_ARGS = {
    "owner": "ekaterina.pavlova",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=15),
}


def _path(filename: str, ds: str) -> str:
    """Файл на конкретную дату: параллельные запуски не мешают друг другу."""
    folder = os.path.join(tempfile.gettempdir(), "etl_currency")
    os.makedirs(folder, exist_ok=True)
    return os.path.join(folder, f"{ds}_{filename}")


def send_failure_alert(context) -> None:
    """on_failure_callback: сообщение в Telegram с деталями упавшей задачи."""
    settings = Variable.get("exchange_rate", deserialize_json=True)
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    text = (
        "❌ DAG не выполнился\n"
        f"DAG: {context['dag'].dag_id}\n"
        f"Задача: {task_instance.task_id if task_instance else 'не определена'}\n"
        f"Дата запуска: {context.get('ds')}\n"
        f"Run ID: {dag_run.run_id if dag_run else '-'}\n"
        f"Исключение: {context.get('exception')}"
    )
    TelegramHook(telegram_conn_id="telegram_default").send_message(
        {"chat_id": settings["telegram_chat_id"], "text": text}
    )


def extract_data(**context) -> str:
    """Шаг 1. Запрос к API за логическую дату, сырой ответ в JSON."""
    ds = context["ds"]
    api = BaseHook.get_connection("exchange_rate")
    url = (
        f"{api.host}?access_key={api.password}"
        f"&start_date={ds}&end_date={ds}&source={SOURCE_CURRENCY}"
    )
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    payload = response.json()
    if not payload.get("success", True):
        raise ValueError(f"API вернул ошибку: {payload.get('error')}")
    s_file = _path("file.json", ds)
    with open(s_file, "w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False)
    return s_file


def transform_data(s_file: str, **context) -> str:
    """Шаг 2. JSON -> плоская таблица: дата, валюта-источник, валюта, курс."""
    with open(s_file, "r", encoding="utf-8") as file:
        data = json.load(file)

    date = next(iter(data["quotes"]))
    quotes = data["quotes"][date]

    frame = pd.DataFrame(quotes.items(), columns=["currency", "value"])
    frame["date"] = date
    frame["currency_source"] = data["source"]
    frame["currency"] = frame["currency"].str[len(SOURCE_CURRENCY):]
    frame = frame[["date", "currency_source", "currency", "value"]]

    if frame.empty:
        raise ValueError(f"За {date} в ответе API нет котировок")
    csv_file = _path("file.csv", context["ds"])
    frame.to_csv(csv_file, index=False)
    return csv_file


def create_table() -> None:
    """Шаг 3. DDL целевой таблицы. Схема совпадает с составом вставки."""
    conn = BaseHook.get_connection("clickhouse_default")
    client = Client(host=conn.host, user=conn.login,
                    password=conn.password, database=conn.schema)
    try:
        client.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                date Date,
                currency_source LowCardinality(String),
                currency LowCardinality(String),
                value Float64
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(date)
            ORDER BY (date, currency_source, currency)
            """
        )
    finally:
        client.disconnect()


def upload_to_clickhouse(csv_file: str, table_name: str, **context) -> None:
    """Шаг 4. Идемпотентная загрузка среза за дату."""
    ds = context["ds"]
    frame = pd.read_csv(csv_file)
    conn = BaseHook.get_connection("clickhouse_default")
    client = Client(host=conn.host, user=conn.login,
                    password=conn.password, database=conn.schema)
    try:
        client.execute(f"ALTER TABLE {table_name} DELETE WHERE date = %(ds)s", {"ds": ds})
        client.execute(
            f"INSERT INTO {table_name} (date, currency_source, currency, value) VALUES",
            frame.to_dict("records"),
        )
    finally:
        client.disconnect()


with DAG(
    dag_id="etl_currency_with_telegram_alert",
    description="Учебный ETL с алертом в Telegram при падении задачи",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": send_failure_alert},
    tags=["learning", "etl", "clickhouse", "telegram"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        op_kwargs={"s_file": "{{ ti.xcom_pull(task_ids='extract_data') }}"},
    )

    create_table_task = PythonOperator(
        task_id="create_table",
        python_callable=create_table,
    )

    upload_task = PythonOperator(
        task_id="upload_to_clickhouse",
        python_callable=upload_to_clickhouse,
        op_kwargs={
            "csv_file": "{{ ti.xcom_pull(task_ids='transform_data') }}",
            "table_name": TABLE_NAME,
        },
    )

    extract_task >> transform_task >> create_table_task >> upload_task
