# Batch Features Pipeline (Airflow)

Пайплайн автоматизированного расчёта батч‑признаков для ML‑модели на основе данных из PostgreSQL. Результат сохраняется в таблицу `batch_features` (PostgreSQL) и в S3 в формате CSV (по run_date).

## Постановка задачи

Сформировать таблицу признаков по клиентам на заданную дату наблюдения run_date:
- агрегировать события, сессии и заказы за окна 7 и 30 дней до run_date;
- рассчитать признаки: page views, add_to_cart, purchases, уникальные товары, денежные агрегаты, длительность сессий и т.д.;
- сохранить результат в PostgreSQL и S3;
- выполнить валидацию результата (непустота, наличие в S3 и в БД).

**Что делает DAG batch_features**
1. Читает batch_features_run_date из Airflow Variable.
2. Загружает исходные таблицы (customers, sessions, events, orders) из PostgreSQL через ecommerce_db.
3. Строит признаки в функции build_batch_features.
4. Сохраняет CSV локально, затем загружает в S3 (путь: `run_date=YYYY-MM-DD/batch_features.csv`).
5. Выполняет валидацию: проверяет, что файл в S3 не пустой, и что в таблице batch_features есть строки для этого run_date.

Структура репозитория: 
dags: batch_features.py, calculate_batch_features.py
requirements.txt
README.md

**Назначение ключевых файлов:**
- batch_features.py — DAG, определяет задачи и их зависимости, читает переменные и соединения Airflow.
- calculate_batch_features.py — функции загрузки данных, агрегации, построения признаков.
- requirements.txt - фиксация основых зависимостей.
- README.md - описание проекта.

**Соединения (Connections)** 
PostgreSQL
- Connection Id: ecommerce_db
- Conn Type: Postgres
- Host, Port, Login, Password, Schema: данные для подключения к БД с таблицами customers, sessions, events, orders и целевой таблицей batch_features.

В коде используется PostgresHook(postgres_conn_id="ecommerce_db").

S3
- Connection Id: s3_features
- Conn Type: Generic
- Extra:
{
  "bucket": "your-bucket-name",
  "aws_access_key_id": "YOUR_ACCESS_KEY",
  "aws_secret_access_key": "YOUR_SECRET_KEY",
  "endpoint_url": "https://s3.example.com"
}
Поле bucket обязательно: оно читается из extras и используется в коде для загрузки файла.

**Как запустить DAG**
1. В UI Airflow перейдите в Admin → Variables и установите/обновите: batch_features_run_date = 2025-09-01
2. Перейдите к DAG batch_features, убедитесь, что он включён (On/Off переключатель активен).
3. Нажмите Trigger DAG.
4. Дождитесь статуса Success у всех задач

Чтобы запустить на другую дату:
1. Измените batch_features_run_date на новую дату (например, 2025-10-01).
2. Снова нажмите Trigger DAG.

Куда сохраняются результаты
PostgreSQL: таблица batch_features в той же БД, куда указывает соединение ecommerce_db.
Ключевые колонки: customer_id, run_date, признаки за 7/30 дней, денежные агрегаты.

S3: объект по пути: s3://<bucket>/run_date=<YYYY-MM-DD>/batch_features.csv