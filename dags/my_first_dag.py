from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def extract():
    print("Шаг 1: Извлекаем данные из источника")
    print("Например читаем CSV из HDFS")

def transform():
    print("Шаг 2: Обрабатываем данные через PySpark")
    print("Фильтруем, агрегируем, очищаем")

def load():
    print("Шаг 3: Загружаем результат в PostgreSQL")
    print("ETL пайплайн завершён!")

with DAG(
    dag_id='my_first_etl',
    start_date=datetime(2024, 1, 1),
    schedule='@daily',
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id='extract', python_callable=extract)
    t2 = PythonOperator(task_id='transform', python_callable=transform)
    t3 = PythonOperator(task_id='load', python_callable=load)

    t1 >> t2 >> t3
