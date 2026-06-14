from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json

def safe_float(val, default=None):
    try:
        return float(val) if val not in (None, '', 'NA') else default
    except:
        return default

def safe_int(val, default=None):
    try:
        return int(float(val)) if val not in (None, '', 'NA') else default
    except:
        return default

def read_kafka_save_postgres():
    from kafka import KafkaConsumer
    import psycopg2

    print("📥 Подключаемся к Kafka...")
    consumer = KafkaConsumer(
        'loans-raw',
        bootstrap_servers='kafka:9093',
        auto_offset_reset='earliest',
        consumer_timeout_ms=15000,
        group_id='loans-consumer-group-v2',
        max_partition_fetch_bytes=104857600,
        fetch_max_bytes=104857600,
        receive_buffer_bytes=104857600,
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    rows = []
    for message in consumer:
        rows.append(message.value)
    consumer.close()
    print(f"📥 Получено из Kafka: {len(rows)} сообщений")

    if not rows:
        print("⚠️ Нет новых сообщений")
        return

    conn = psycopg2.connect(
        host='postgres', database='airflow',
        user='airflow', password='airflow'
    )
    cur = conn.cursor()

    inserted = 0
    skipped = 0
    for row in rows:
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
                safe_int(row.get('loan_id')),
                safe_int(row.get('user_id')),
                safe_float(row.get('total_loan')),
                safe_int(row.get('year_of_loan')),
                safe_float(row.get('interest')),
                safe_float(row.get('monthly_payment')),
                row.get('class', ''),
                row.get('employer_type', ''),
                row.get('industry', ''),
                row.get('work_year', ''),
                safe_int(row.get('house_exist')),
                row.get('issue_date', ''),
                safe_int(row.get('region')),
                safe_float(row.get('debt_loan_ratio')),
                safe_float(row.get('scoring_low')),
                safe_float(row.get('scoring_high')),
                safe_int(row.get('known_outstanding_loan')),
                safe_int(row.get('isDefault')),
            ))
            inserted += 1
        except Exception as e:
            skipped += 1

    conn.commit()
    print(f"✅ Вставлено в loans: {inserted} | Пропущено: {skipped}")

    cur.execute("DELETE FROM risk_by_industry;")
    cur.execute("""
        INSERT INTO risk_by_industry
            (industry, total_loans, default_count, default_rate, avg_loan, avg_interest, avg_debt_ratio)
        SELECT
            industry,
            COUNT(*) as total_loans,
            SUM(is_default) as default_count,
            ROUND(AVG(is_default::DECIMAL) * 100, 2) as default_rate,
            ROUND(AVG(total_loan)::DECIMAL, 2) as avg_loan,
            ROUND(AVG(interest)::DECIMAL, 3) as avg_interest,
            ROUND(AVG(debt_loan_ratio)::DECIMAL, 4) as avg_debt_ratio
        FROM loans
        WHERE industry IS NOT NULL AND industry != ''
        GROUP BY industry
        ORDER BY default_rate DESC;
    """)

    cur.execute("DELETE FROM risk_by_region;")
    cur.execute("""
        INSERT INTO risk_by_region
            (region, total_loans, default_count, default_rate, avg_loan, avg_scoring)
        SELECT
            region,
            COUNT(*) as total_loans,
            SUM(is_default) as default_count,
            ROUND(AVG(is_default::DECIMAL) * 100, 2) as default_rate,
            ROUND(AVG(total_loan)::DECIMAL, 2) as avg_loan,
            ROUND(AVG((scoring_low + scoring_high) / 2)::DECIMAL, 4) as avg_scoring
        FROM loans
        WHERE region IS NOT NULL
        GROUP BY region
        ORDER BY default_rate DESC;
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Аналитика по отраслям и регионам обновлена!")

with DAG(
    dag_id='loans_kafka_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['kafka', 'postgres', 'loans'],
) as dag:

    consume = PythonOperator(
        task_id='read_kafka_save_postgres',
        python_callable=read_kafka_save_postgres,
    )
