from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json, csv, io

def read_minio_send_kafka():
    import boto3
    from kafka import KafkaProducer

    # Читаем CSV из MinIO
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin'
    )

    response = s3.get_object(Bucket='kafka-data', Key='sales_data.csv')
    content = response['Body'].read().decode('utf-8')
    reader = csv.DictReader(io.StringIO(content))
    rows = list(reader)
    print(f"📂 Прочитано из MinIO: {len(rows)} строк")

    # Отправляем в Kafka
    producer = KafkaProducer(
        bootstrap_servers='kafka:9093',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    for row in rows:
        producer.send('sales-topic', value=row)
        print(f"📤 Отправлено: {row}")

    producer.flush()
    producer.close()
    print(f"✅ Все {len(rows)} записей отправлены в Kafka!")

with DAG(
    dag_id='minio_to_kafka',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['kafka', 'minio'],
) as dag:

    produce = PythonOperator(
        task_id='read_minio_send_kafka',
        python_callable=read_minio_send_kafka,
    )
