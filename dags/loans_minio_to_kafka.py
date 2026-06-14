from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json, csv, io

def read_minio_send_kafka():
    import boto3
    from kafka import KafkaProducer

    print("📂 Подключаемся к MinIO...")
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin'
    )

    response = s3.get_object(Bucket='loan-data', Key='train_public.csv')
    content = response['Body'].read().decode('utf-8-sig')
    reader = csv.DictReader(io.StringIO(content))
    rows = list(reader)
    print(f"📂 Прочитано из MinIO: {len(rows)} строк")

    producer = KafkaProducer(
        bootstrap_servers='kafka:9093',
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
        batch_size=16384,
        linger_ms=0,
        max_request_size=1048576,
    )

    sent = 0
    errors = 0
    for row in rows:
        try:
            if not row.get('loan_id') or not row.get('user_id'):
                errors += 1
                continue
            producer.send('loans-raw', value=row)
            sent += 1
            if sent % 1000 == 0:
                producer.flush()
                print(f"📤 Отправлено: {sent}...")
        except Exception as e:
            print(f"⚠️ Ошибка: {e}")
            errors += 1

    producer.flush()
    producer.close()
    print(f"✅ Отправлено: {sent} | Пропущено: {errors}")

with DAG(
    dag_id='loans_minio_to_kafka',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['kafka', 'minio', 'loans'],
) as dag:

    produce = PythonOperator(
        task_id='read_minio_send_kafka',
        python_callable=read_minio_send_kafka,
    )
