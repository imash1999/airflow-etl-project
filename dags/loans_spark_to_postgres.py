from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def process_with_spark():
    from kafka import KafkaConsumer
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, avg, count, sum, round
    import boto3
    import tempfile, os

    # Шаг 1: Читаем сигнал из Kafka
    print("📥 Читаем сигнал из Kafka...")
    consumer = KafkaConsumer(
        'loan-signals',
        bootstrap_servers='kafka:9093',
        auto_offset_reset='earliest',
        consumer_timeout_ms=10000,
        group_id='spark-consumer-group',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    signal = None
    for message in consumer:
        signal = message.value
        print(f"📨 Получен сигнал: {signal}")
        break
    consumer.close()

    if not signal:
        print("⚠️ Нет сигналов в Kafka")
        return

    # Шаг 2: Читаем CSV из MinIO
    print(f"📂 Читаем {signal['file']} из MinIO...")
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin'
    )
    response = s3.get_object(Bucket=signal['bucket'], Key=signal['file'])
    content = response['Body'].read().decode('utf-8-sig')

    # Сохраняем во временный файл (НЕ удаляем до конца Spark)
    tmp_file = tempfile.NamedTemporaryFile(
        mode='w', suffix='.csv', delete=False, encoding='utf-8'
    )
    tmp_file.write(content)
    tmp_file.close()
    tmp_path = tmp_file.name
    print(f"💾 Временный файл: {tmp_path}")

    try:
        # Шаг 3: Запускаем Spark
        print("⚡ Запускаем Spark...")
        spark = SparkSession.builder \
            .appName("LoanRiskAnalysis") \
            .master("local[2]") \
            .config("spark.driver.memory", "1g") \
            .config("spark.sql.shuffle.partitions", "4") \
            .getOrCreate()

        spark.sparkContext.setLogLevel("ERROR")

        df = spark.read.csv(tmp_path, header=True, inferSchema=True)
        total = df.count()
        print(f"✅ Spark загрузил: {total} строк")

        # Шаг 4: Трансформация
        df = df.withColumnRenamed('isDefault', 'is_default')
        df_clean = df.filter(
            col('loan_id').isNotNull() &
            col('is_default').isNotNull()
        ).cache()

        # Шаг 5: Собираем аналитику через Spark ДО записи в Postgres
        print("📊 Считаем аналитику по отраслям...")
        industry_stats = df_clean.filter(
            col('industry').isNotNull() & (col('industry') != '')
        ).groupBy('industry').agg(
            count('*').alias('total_loans'),
            sum('is_default').alias('default_count'),
            round(avg('is_default') * 100, 2).alias('default_rate'),
            round(avg('total_loan'), 2).alias('avg_loan'),
            round(avg('interest'), 3).alias('avg_interest'),
            round(avg('debt_loan_ratio'), 4).alias('avg_debt_ratio')
        ).orderBy('default_rate', ascending=False).collect()

        print("📊 Считаем аналитику по регионам...")
        region_stats = df_clean.filter(
            col('region').isNotNull()
        ).groupBy('region').agg(
            count('*').alias('total_loans'),
            sum('is_default').alias('default_count'),
            round(avg('is_default') * 100, 2).alias('default_rate'),
            round(avg('total_loan'), 2).alias('avg_loan'),
            round(avg((col('scoring_low') + col('scoring_high')) / 2), 4).alias('avg_scoring')
        ).orderBy('default_rate', ascending=False).collect()

        print("💾 Собираем данные loans...")
        rows_data = df_clean.select(
            'loan_id', 'user_id', 'total_loan', 'year_of_loan',
            'interest', 'monthly_payment', 'class',
            'employer_type', 'industry', 'work_year',
            'house_exist', 'issue_date', 'region',
            'debt_loan_ratio', 'scoring_low', 'scoring_high',
            'known_outstanding_loan', 'is_default'
        ).collect()

        spark.stop()

    finally:
        os.unlink(tmp_path)
        print("🗑️ Временный файл удалён")

    # Шаг 6: Сохраняем в PostgreSQL
    import psycopg2
    print("🐘 Сохраняем в PostgreSQL...")
    conn = psycopg2.connect(
        host='postgres', database='airflow',
        user='airflow', password='airflow'
    )
    cur = conn.cursor()

    cur.execute("DELETE FROM loans;")
    cur.execute("DELETE FROM risk_by_industry;")
    cur.execute("DELETE FROM risk_by_region;")
    conn.commit()

    inserted = 0
    for row in rows_data:
        try:
            cur.execute("""
                INSERT INTO loans (
                    loan_id, user_id, total_loan, year_of_loan,
                    interest, monthly_payment, class,
                    employer_type, industry, work_year,
                    house_exist, issue_date, region,
                    debt_loan_ratio, scoring_low, scoring_high,
                    known_outstanding_loan, is_default
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (loan_id) DO NOTHING
            """, (
                row.loan_id, row.user_id, row.total_loan, row.year_of_loan,
                row.interest, row.monthly_payment, row['class'],
                row.employer_type, row.industry, row.work_year,
                row.house_exist, row.issue_date, row.region,
                row.debt_loan_ratio, row.scoring_low, row.scoring_high,
                row.known_outstanding_loan, row.is_default
            ))
            inserted += 1
        except:
            pass
    conn.commit()
    print(f"✅ Вставлено в loans: {inserted}")

    for row in industry_stats:
        cur.execute("""
            INSERT INTO risk_by_industry
                (industry, total_loans, default_count, default_rate, avg_loan, avg_interest, avg_debt_ratio)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
        """, (
            row.industry, row.total_loans, row.default_count,
            row.default_rate, row.avg_loan, row.avg_interest, row.avg_debt_ratio
        ))

    for row in region_stats:
        cur.execute("""
            INSERT INTO risk_by_region
                (region, total_loans, default_count, default_rate, avg_loan, avg_scoring)
            VALUES (%s,%s,%s,%s,%s,%s)
        """, (
            row.region, row.total_loans, row.default_count,
            row.default_rate, row.avg_loan, row.avg_scoring
        ))

    conn.commit()
    cur.close()
    conn.close()
    print("🎉 Pipeline завершён успешно!")

with DAG(
    dag_id='loans_spark_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['spark', 'kafka', 'postgres', 'loans'],
) as dag:

    process = PythonOperator(
        task_id='process_with_spark',
        python_callable=process_with_spark,
        execution_timeout=None,
    )
