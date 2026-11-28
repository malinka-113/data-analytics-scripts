Учебный ETL-пайплайн: курсы валют из API -> ClickHouse.

Задание выполнено в рамках практикума «Apache Airflow для аналитика» (Stepik).
Исходное решение сделано в Google Colab; здесь оно приведено к виду,
пригодному для запуска в Airflow: секреты вынесены из кода, исправлены
ошибки передачи параметров, загрузка сделана идемпотентной.

Пайплайн:
    extract_data        -- забирает курсы валют из API за логическую дату
    transform_data      -- разбирает JSON, приводит к табличному виду
    upload_to_clickhouse-- создаёт таблицу и грузит срез за дату

Секреты читаются из переменных окружения (или Airflow Connection):
    EXCHANGERATE_API_KEY, CH_HOST, CH_USER, CH_PASSWORD, CH_DATABASE
"""

import json
import os
import tempfile
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from clickhouse_driver import Client

API_URL = "https://api.exchangerate.host/timeframe"
SOURCE_CURRENCY = "USD"
TABLE_NAME = "currency_data_usd"

DEFAULT_ARGS = {
    "owner": "ekaterina.pavlova",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=15),
}


def _workdir() -> str:
    """Отдельный каталог на каждый запуск, чтобы задачи не делили файлы."""
    path = os.path.join(tempfile.gettempdir(), "etl_currency")
    os.makedirs(path, exist_ok=True)
    return path


def extract_data(**context) -> str:
    """Шаг 1. GET к API за логическую дату запуска, ответ сохраняем в JSON."""
    ds = context["ds"]
    params = {
        "access_key": os.environ["EXCHANGERATE_API_KEY"],
        "source": SOURCE_CURRENCY,
        "start_date": ds,
        "end_date": ds,
    }
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()

    if not payload.get("success", True):
        raise ValueError(f"API вернул ошибку: {payload.get('error')}")

    json_file = os.path.join(_workdir(), f"extracted_{ds}.json")
    with open(json_file, "w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False)
    return json_file


def transform_data(json_file: str, **context) -> str:
    """Шаг 2. JSON -> плоская таблица: дата, валюта-источник, валюта, курс."""
    ds = context["ds"]
    with open(json_file, "r", encoding="utf-8") as file:
        payload = json.load(file)

    quotes = payload["quotes"][ds]
    rows = [
        {
            "date": ds,
            "currency_source": SOURCE_CURRENCY,
            "currency": pair[len(SOURCE_CURRENCY):],
            "value": float(value),
        }
        for pair, value in quotes.items()
    ]
    if not rows:
        raise ValueError(f"За {ds} в ответе API нет котировок")

    csv_file = os.path.join(_workdir(), f"transformed_{ds}.csv")
    pd.DataFrame(rows).to_csv(csv_file, sep=",", encoding="utf-8", index=False)
    return csv_file


def upload_to_clickhouse(csv_file: str, **context) -> None:
    """Шаг 3. Идемпотентная загрузка среза за дату в ClickHouse."""
    ds = context["ds"]
    frame = pd.read_csv(csv_file)

    # Клиент создаётся внутри задачи, а не при парсинге DAG.
    client = Client(
        host=os.environ["CH_HOST"],
        user=os.environ["CH_USER"],
        password=os.environ["CH_PASSWORD"],
        database=os.environ.get("CH_DATABASE", "sandbox"),
    )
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
        # Повторный запуск за ту же дату не создаёт дублей:
        # сначала удаляем срез, затем пишем заново.
        client.execute(
            f"ALTER TABLE {TABLE_NAME} DELETE WHERE date = %(ds)s",
            {"ds": ds},
        )
        client.execute(
            f"INSERT INTO {TABLE_NAME} (date, currency_source, currency, value) VALUES",
            frame.to_dict("records"),
        )
    finally:
        client.disconnect()


with DAG(
    dag_id="etl_currency_to_clickhouse",
    description="Учебный ETL: курсы валют из API в ClickHouse",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["learning", "etl", "clickhouse"],
) as dag:

    t_extract = PythonOperator(task_id="extract_data", python_callable=extract_data)

    t_transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        op_kwargs={"json_file": "{{ ti.xcom_pull(task_ids='extract_data') }}"},
    )

    t_upload = PythonOperator(
        task_id="upload_to_clickhouse",
        python_callable=upload_to_clickhouse,
        op_kwargs={"csv_file": "{{ ti.xcom_pull(task_ids='transform_data') }}"},
    )

    t_extract >> t_transform >> t_upload
