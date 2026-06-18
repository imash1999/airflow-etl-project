Financial Risk Data Pipeline

Real-time data pipeline for analyzing credit risk in banking data.

Architecture

MinIO (CSV) → Kafka (Signal) → Airflow → PySpark → PostgreSQL

Technology Stack

| Technology     | Version | Role                      |
| -------------- | ------- | ------------------------- |
| Apache Airflow | 3.2.2   | Pipeline Orchestrator     |
| Apache Kafka   | 7.4.0   | Event Bus                 |
| Apache Spark   | 3.5.0   | Data Processing           |
| MinIO          | latest  | Object Storage (S3)       |
| PostgreSQL     | 16      | Analytical Data Warehouse |
| Python         | 3.13    | DAG Development Language  |

Pipeline

* MinIO stores the source CSV file containing banking data (10,000 loans)
* Kafka receives a signal about a new file (`loan-signals` topic)
* Airflow DAG 1 (`loans_signal_to_kafka`) sends a signal to Kafka
* Airflow DAG 2 (`loans_spark_to_postgres`) reads the signal and launches a PySpark job
* PySpark reads the CSV file from MinIO, transforms the data, and calculates analytics
* PostgreSQL stores the results in 3 tables

Project Structure

```text
airflow-project/

├── dags/

│   ├── loans_signal_to_kafka.py      # DAG 1: Send signal to Kafka

│   ├── loans_spark_to_postgres.py    # DAG 2: Spark processing

│   ├── minio_to_kafka_dag.py         # DAG: MinIO → Kafka

│   └── kafka_to_postgres_dag.py      # DAG: Kafka → PostgreSQL

├── docker-compose.yaml               # Airflow + PostgreSQL + MinIO

└── README.md

kafka-test/

├── docker-compose.yml                # Kafka + Zookeeper

├── producer.py                       # Test Producer

└── consumer.py                       # Test Consumer
```

PostgreSQL Tables

```sql
loans              -- all loans (10,000 records)
risk_by_industry   -- default risk by industry
risk_by_region     -- default risk by region
```

Getting Started

1. Start Kafka

```bash
cd kafka-test
docker-compose up -d

docker network connect airflow-project_default kafka
docker network connect airflow-project_default zookeeper
```

2. Start Airflow, MinIO, and PostgreSQL

```bash
cd airflow-project
docker-compose up -d
```

3. Create PostgreSQL Tables

```bash
docker exec -it airflow-project-postgres-1 psql -U airflow -d airflow << 'SQL'
CREATE TABLE IF NOT EXISTS loans (
    loan_id BIGINT PRIMARY KEY,
    user_id BIGINT,
    total_loan DECIMAL(15,2),
    year_of_loan INTEGER,
    interest DECIMAL(8,3),
    monthly_payment DECIMAL(15,2),
    class VARCHAR(5),
    employer_type VARCHAR(100),
    industry VARCHAR(100),
    work_year VARCHAR(20),
    house_exist INTEGER,
    issue_date VARCHAR(20),
    region INTEGER,
    debt_loan_ratio DECIMAL(10,4),
    scoring_low DECIMAL(10,4),
    scoring_high DECIMAL(10,4),
    known_outstanding_loan INTEGER,
    is_default INTEGER,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS risk_by_industry (
    id SERIAL PRIMARY KEY,
    industry VARCHAR(100),
    total_loans INTEGER,
    default_count INTEGER,
    default_rate DECIMAL(8,4),
    avg_loan DECIMAL(15,2),
    avg_interest DECIMAL(8,3),
    avg_debt_ratio DECIMAL(10,4),
    calculated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS risk_by_region (
    id SERIAL PRIMARY KEY,
    region INTEGER,
    total_loans INTEGER,
    default_count INTEGER,
    default_rate DECIMAL(8,4),
    avg_loan DECIMAL(15,2),
    avg_scoring DECIMAL(10,4),
    calculated_at TIMESTAMP DEFAULT NOW()
);
SQL
```

4. Upload Data to MinIO

```bash
python3 -c "
import boto3

s3 = boto3.client(
    's3',
    endpoint_url='http://localhost:9001',
    aws_access_key_id='minioadmin',
    aws_secret_access_key='minioadmin'
)

s3.create_bucket(Bucket='loan-data')
s3.upload_file('train_public.csv', 'loan-data', 'train_public.csv')

print('Done!')
"
```

5. Run the Pipeline in Airflow UI

Open:

http://localhost:8080

Run:

* `loans_signal_to_kafka`
* `loans_spark_to_postgres`

Web Interfaces

| Service | URL                   | Credentials           |
| ------- | --------------------- | --------------------- |
| Airflow | http://localhost:8080 | admin/admin           |
| MinIO   | http://localhost:9002 | minioadmin/minioadmin |

Note

The dataset (`train_public.csv`) is not included in the repository for security and data protection reasons.
