from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def send_signal_to_kafka():
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers='kafka:9093',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    signal = {
        "bucket": "loan-data",
        "file": "train_public.csv",
        "timestamp": datetime.now().isoformat(),
        "rows": 10000
    }

    producer.send('loan-signals', value=signal)
    producer.flush()
    producer.close()
    print(f"✅ Сигнал отправлен в Kafka: {signal}")

with DAG(
    dag_id='loans_signal_to_kafka',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['kafka', 'loans'],
) as dag:

    signal = PythonOperator(
        task_id='send_signal',
        python_callable=send_signal_to_kafka,
    )
