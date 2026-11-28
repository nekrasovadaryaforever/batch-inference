from datetime import datetime
from pathlib import Path
from typing import Any, Dict

import boto3
import pandas as pd
from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from botocore.exceptions import ClientError

# Импорт функций из модуля с логикой расчёта признаков

from calculate_batch_features import (
    load_source_tables,
    build_batch_features,
    save_features,  
)

DAG_ID = "batch_features"
POSTGRES_CONN_ID = "ecommerce_db"  # Connection ID для PostgreSQL
S3_CONN_ID = "s3_features"          # Connection ID для S3
DEFAULT_OUTPUT_DIR = "/tmp/batch_features"


def get_postgres_uri() -> str:
    """Возвращает URI подключения к PostgreSQL из Airflow Connection."""
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    return hook.get_uri()


def get_s3_client_and_bucket() -> tuple[boto3.client, str]:
    """Создаёт S3-клиент и возвращает bucket из Airflow Connection `extra`."""
    connection = BaseHook.get_connection(S3_CONN_ID)
    extras = connection.extra_dejson

    bucket = extras.get("bucket")
    if not bucket:
        raise ValueError(f"Missing required `bucket` in extras for connection `{S3_CONN_ID}`")

    client = boto3.client(
        "s3",
        aws_access_key_id=extras.get("aws_access_key_id"),
        aws_secret_access_key=extras.get("aws_secret_access_key"),
        endpoint_url=extras.get("endpoint_url"),
    )
    return client, bucket


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["batch-features"],
) as dag:

    @task(task_id="build_and_upload_features")
    def build_and_upload_features() -> Dict[str, Any]:
        # 1. Получаем run_date из Airflow Variable
        run_date_str = Variable.get("batch_features_run_date")
        run_date = pd.to_datetime(run_date_str, utc=True)

        # 2. Загружаем исходные данные из PostgreSQL
        conn_uri = get_postgres_uri()
        data = load_source_tables(conn_id="ecommerce_db", run_date=run_date)

        # 3. Строим признаки (вся логика внутри модуля calculate_batch_features)
        features = build_batch_features(data, run_date)

        # Проверка на пустой результат сразу после расчёта
        if features.empty:
            raise ValueError("Resulting features DataFrame is empty")

        # 4. Сохраняем локально (временный файл перед загрузкой в S3)
        local_dir = Path(DEFAULT_OUTPUT_DIR) / f"run_date={run_date.strftime('%Y-%m-%d')}"
        local_dir.mkdir(parents=True, exist_ok=True)
        local_path = local_dir / "batch_features.csv"

        features.to_csv(local_path, index=False)

        # 5. Загружаем в S3 по отдельному пути для каждой даты
        s3_client, s3_bucket = get_s3_client_and_bucket()
        s3_key = f"run_date={run_date.strftime('%Y-%m-%d')}/batch_features.csv"
        s3_client.upload_file(str(local_path), s3_bucket, s3_key)

        return {
            "run_date": run_date_str,
            "rows": len(features),
            "s3_bucket": s3_bucket,
            "s3_key": s3_key,
        }

    @task(task_id="validate_saved_result")
    def validate_saved_result(result_info: Dict[str, Any]) -> None:
        rows = int(result_info["rows"])
        if rows <= 0:
            raise ValueError("Saved feature file is empty")

        s3_client, _ = get_s3_client_and_bucket()
        s3_bucket = str(result_info["s3_bucket"])
        s3_key = str(result_info["s3_key"])

        try:
            metadata = s3_client.head_object(Bucket=s3_bucket, Key=s3_key)
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code")
            if error_code in {"404", "NoSuchKey", "NotFound"}:
                raise FileNotFoundError(f"S3 object was not found: s3://{s3_bucket}/{s3_key}") from error
            raise

        content_length = int(metadata.get("ContentLength", 0))
        if content_length <= 0:
            raise ValueError(f"S3 object is empty: s3://{s3_bucket}/{s3_key} (size={content_length})")

        print(f"✅ Validation passed: {rows} rows, S3 size={content_length} bytes")

    # Оркестрация задач
    validation_result = validate_saved_result(build_and_upload_features())
