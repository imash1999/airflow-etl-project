from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def send_to_kafka():
    from kafka import KafkaProducer
    
    producer = KafkaProducer(
        bootstrap_servers='kafka:9093',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    messages = [
        {"source": "airflow", "event": "dag_started", "value": i}
        for i in range(5)
    ]
    
    for msg in messages:
        producer.send('airflow-topic', value=msg)
        print(f"📤 Отправлено: {msg}")
    
    producer.flush()
    producer.close()
    print("✅ Все сообщения отправлены!")

with DAG(
    dag_id='kafka_producer_dag',
    start_date=datetime(2024, 1, 1),
    schedule='*/2 * * * *',  # каждые 2 минуты
    catchup=False,
    tags=['kafka'],
) as dag:

    produce = PythonOperator(
        task_id='send_messages_to_kafka',
        python_callable=send_to_kafka,
    )
