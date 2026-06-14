from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def read_kafka_save_postgres():
    from kafka import KafkaConsumer
    import psycopg2

    # Читаем из Kafka
    consumer = KafkaConsumer(
        'sales-topic',
        bootstrap_servers='kafka:9093',
        auto_offset_reset='earliest',
        consumer_timeout_ms=8000,
        group_id='sales-consumer-group',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    rows = []
    for message in consumer:
        rows.append(message.value)
        print(f"📥 Получено: {message.value}")
    consumer.close()

    if not rows:
        print("⚠️ Нет новых сообщений")
        return

    # Сохраняем в PostgreSQL
    conn = psycopg2.connect(
        host='postgres',
        database='airflow',
        user='airflow',
        password='airflow'
    )
    cur = conn.cursor()

    for row in rows:
        cur.execute("""
            INSERT INTO sales (id, product, category, amount, date)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            int(row['id']),
            row['product'],
            row['category'],
            float(row['amount']),
            row['date']
        ))

    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ Сохранено в PostgreSQL: {len(rows)} записей!")

with DAG(
    dag_id='kafka_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['kafka', 'postgres'],
) as dag:

    consume = PythonOperator(
        task_id='read_kafka_save_postgres',
        python_callable=read_kafka_save_postgres,
    )
