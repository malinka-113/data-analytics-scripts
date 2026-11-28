# Airflow DAG — учебные ETL-пайплайны

Задания практикума «Apache Airflow для аналитика» (Stepik). Постановка задач — курса, код решений — мой.

Исходные решения делались в Google Colab. Здесь они приведены к виду, пригодному для запуска в Airflow: секреты вынесены из кода в переменные окружения, дата берётся из контекста запуска, загрузки сделаны идемпотентными.

---

## Что здесь

| Файл | Пайплайн | Статус |
|------|----------|--------|
| `etl_currency_clickhouse_dag.py` | Курсы валют из REST API → JSON → CSV → ClickHouse | готов |
| `telegram_alert_dag.py` | Тот же ETL с алертом в Telegram при падении задачи: Connections, Variables, on_failure_callback | готов |

---

## 1. ETL: курсы валют в ClickHouse

**DAG:** `etl_currency_to_clickhouse`, запуск ежедневно.

Три задачи, связанные последовательно:

```
extract_data  →  transform_data  →  upload_to_clickhouse
```

**extract_data** — GET-запрос к API курсов валют за логическую дату запуска (`ds`), проверка HTTP-статуса и флага `success` в ответе, сохранение сырого JSON во временный каталог. Путь к файлу возвращается через XCom.

**transform_data** — разбор JSON, извлечение котировок за дату, нормализация валютной пары (`USDRUB` → `RUB`), сборка плоской таблицы в pandas и выгрузка в CSV. Путь к CSV передаётся дальше через XCom.

**upload_to_clickhouse** — создание таблицы при отсутствии и загрузка среза за дату:

```sql
CREATE TABLE IF NOT EXISTS currency_data_usd (
    date Date,
    currency_source LowCardinality(String),
    currency LowCardinality(String),
    value Float64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, currency_source, currency)
```

Перед вставкой срез за дату удаляется (`ALTER TABLE ... DELETE WHERE date = ...`), поэтому повторный запуск за тот же день не создаёт дублей.

### Что здесь важно с инженерной точки зрения

- **Клиент ClickHouse создаётся внутри задачи**, а не на верхнем уровне файла: планировщик парсит DAG каждые несколько секунд, и подключение при парсинге открывало бы соединения постоянно.
- **Дата не зашита в код** — берётся из `context["ds"]`, иначе ежедневный пайплайн грузил бы один и тот же день.
- **Имена файлов содержат дату** — параллельные запуски за разные периоды не перезаписывают данные друг друга.
- **`catchup=False`** — при первом включении Airflow не догоняет все даты от `start_date`.
- **`retries=2`, `retry_delay=5m`, `execution_timeout=15m`** — сетевая ошибка не валит пайплайн с первого раза.

---

## 2. ETL с алертом в Telegram при падении

**DAG:** `etl_currency_with_telegram_alert`.

```
extract_data → transform_data → create_table → upload_to_clickhouse
```

Отличия от первого пайплайна — в работе с окружением Airflow и обработке ошибок:

- **Connections.** Доступы к ClickHouse и к API курсов валют берутся из `BaseHook.get_connection(...)`, а не из кода: `clickhouse_default` и `exchange_rate`.
- **Variables.** Конфигурация пайплайна хранится в `Variable.get("exchange_rate", deserialize_json=True)`, включая `chat_id` для алертов.
- **Шаблонизация.** Дата подставляется через `{{ ds }}`, поэтому один и тот же код отрабатывает за логическую дату запуска и его можно повторить за прошлый период.
- **XCom.** Пути к промежуточным файлам передаются между задачами через `ti.xcom_pull`, имена файлов содержат дату.
- **Алерт при падении.** `on_failure_callback` отправляет сообщение в Telegram через `TelegramHook`: dag_id, task_id, дата запуска, run_id и текст исключения. Callback срабатывает при падении любой задачи и не требует `trigger_rule`.
- **`max_active_runs=1`** — исторические запуски не конфликтуют за одни и те же срезы данных.
- **DDL отдельным шагом.** Задача `create_table` создаёт таблицу со схемой, точно соответствующей составу вставки.

## Что отрабатывала

- DAG на Python: `schedule`, `start_date`, `catchup`, `default_args`, `tags`
- Зависимости задач (`>>`) и передача данных через XCom
- `PythonOperator`, `op_args` и `op_kwargs`, работа с контекстом запуска
- Извлечение данных из REST API, обработка ошибок ответа, разбор JSON
- Нормализация данных в pandas, выгрузка в CSV
- Загрузка в ClickHouse: DDL, `MergeTree`, партиционирование, идемпотентная вставка
- Обработка сбоев: `retries`, `retry_delay`, `execution_timeout`
- Airflow Connections и Variables: доступы и конфигурация вне кода
- Шаблонизация Jinja (`{{ ds }}`), работа с логической датой запуска
- `on_failure_callback` и `TelegramHook` для алертов при падении задач
- `max_active_runs`, `schedule`, `catchup=False`
- Вынос секретов из кода в переменные окружения

---

## Запуск

**1. Зависимости**

```bash
pip install -r requirements.txt
```

Версию Airflow в `requirements.txt` укажите ту, на которой выполнялись задания.

**2. Секреты**

Задайте переменные окружения (или создайте Airflow Variables / Connection):

```bash
export EXCHANGERATE_API_KEY="ваш_ключ"
export CH_HOST="адрес_сервера"
export CH_USER="пользователь"
export CH_PASSWORD="пароль"
export CH_DATABASE="база"

# Для второго DAG доступы задаются в Airflow, а не в окружении:
#   Connection clickhouse_default, Connection exchange_rate,
#   Connection telegram_default (токен бота),
#   Variable exchange_rate — JSON с telegram_chat_id и параметрами.
```

В репозитории секретов нет и быть не должно. Файл `.gitignore` в корне исключает `.env` и подобные файлы из коммитов.

**3. Airflow**

Поднять Airflow 2.x локально — например, через docker-compose из [официальной документации](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html). Скопировать файлы DAG в папку `dags/`, включить DAG в веб-интерфейсе.

---

## Примечание

Это учебные работы, а не промышленные пайплайны. Они демонстрируют понимание оркестрации: как устроен DAG, как связаны задачи, что происходит при сбое и повторном запуске. В промышленном контуре я использую Airflow для мониторинга загрузок и разбора инцидентов по логам.
