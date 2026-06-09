import pandas as pd
import boto3
import psycopg2
from io import StringIO
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# Настройки MinIO
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET_NAME = "my-bucket"
FILE_NAME = "sales.csv"

# Настройки PostgreSQL
PG_HOST = "postgres"
PG_PORT = 5432
PG_DB = "airflow"
PG_USER = "airflow"
PG_PASS = "airflow"

def extract():
    # Создаём тестовые данные
    data = {
        'date': ['2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05'],
        'city': ['Tashkent', 'Samarkand', 'Tashkent', 'Bukhara', 'Samarkand'],
        'product': ['Laptop', 'Phone', 'Tablet', 'Laptop', 'Phone'],
        'amount': [1200, 800, 450, 1500, 750],
        'quantity': [2, 5, 3, 1, 4]
    }
    df = pd.DataFrame(data)

    # Загружаем CSV в MinIO
    s3 = boto3.client('s3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    )
    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False)
    s3.put_object(Bucket=BUCKET_NAME, Key=FILE_NAME, Body=csv_buffer.getvalue())
    print(f"Загружено {len(df)} строк в MinIO: {BUCKET_NAME}/{FILE_NAME}")

def transform():
    # Читаем CSV из MinIO
    s3 = boto3.client('s3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    )
    obj = s3.get_object(Bucket=BUCKET_NAME, Key=FILE_NAME)
    df = pd.read_csv(obj['Body'])

    # Обрабатываем — считаем сумму продаж по городам
    result = df.groupby('city').agg(
        total_amount=('amount', 'sum'),
        total_quantity=('quantity', 'sum')
    ).reset_index()

    print("Результат обработки:")
    print(result)

    # Сохраняем результат обратно в MinIO
    csv_buffer = StringIO()
    result.to_csv(csv_buffer, index=False)
    s3.put_object(Bucket=BUCKET_NAME, Key='result.csv', Body=csv_buffer.getvalue())
    print("Результат сохранён в MinIO: my-bucket/result.csv")

def load():
    # Читаем результат из MinIO
    s3 = boto3.client('s3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    )
    obj = s3.get_object(Bucket=BUCKET_NAME, Key='result.csv')
    df = pd.read_csv(obj['Body'])

    # Пишем в PostgreSQL
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    cur = conn.cursor()

    # Создаём таблицу если не существует
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sales_by_city (
            city VARCHAR(100),
            total_amount INTEGER,
            total_quantity INTEGER,
            updated_at TIMESTAMP DEFAULT NOW()
        )
    """)

    # Очищаем и вставляем свежие данные
    cur.execute("DELETE FROM sales_by_city")
    for _, row in df.iterrows():
        cur.execute(
            "INSERT INTO sales_by_city (city, total_amount, total_quantity) VALUES (%s, %s, %s)",
            (row['city'], row['total_amount'], row['total_quantity'])
        )

    conn.commit()
    cur.close()
    conn.close()
    print(f"Загружено {len(df)} строк в PostgreSQL таблицу sales_by_city")

with DAG(
    dag_id='etl_minio_postgres',
    start_date=datetime(2024, 1, 1),
    schedule='@daily',
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id='extract', python_callable=extract)
    t2 = PythonOperator(task_id='transform', python_callable=transform)
    t3 = PythonOperator(task_id='load', python_callable=load)

    t1 >> t2 >> t3
