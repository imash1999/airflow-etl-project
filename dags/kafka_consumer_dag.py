from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def read_from_kafka():
    from kafka import KafkaConsumer
    
    consumer = KafkaConsumer(
        'airflow-topic',
        bootstrap_servers='kafka:9093',
        auto_offset_reset='earliest',
        consumer_timeout_ms=5000,  # остановится через 5 сек если нет сообщений
        group_id='airflow-consumer-group',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    
    messages = []
    for message in consumer:
        print(f"📥 Получено: {message.value}")
        messages.append(message.value)
    
    consumer.close()
    print(f"✅ Всего прочитано: {len(messages)} сообщений")
    return messages

with DAG(
    dag_id='kafka_consumer_dag',
    start_date=datetime(2024, 1, 1),
    schedule='*/3 * * * *',  # каждые 3 минуты
    catchup=False,
    tags=['kafka'],
) as dag:

    consume = PythonOperator(
        task_id='read_messages_from_kafka',
        python_callable=read_from_kafka,
    )
