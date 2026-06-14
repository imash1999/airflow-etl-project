# 🏦 Financial Risk Data Pipeline

Real-time data pipeline для анализа кредитных рисков банковских данных.

## 🏗️ Архитектура
MinIO (CSV) → Kafka (сигнал) → Airflow → PySpark → PostgreSQL
## 🛠️ Стек технологий

| Технология | Версия | Роль |
|------------|--------|------|
| Apache Airflow | 3.2.2 | Оркестратор pipeline |
| Apache Kafka | 7.4.0 | Event bus (шина событий) |
| Apache Spark | 3.5.0 | Обработка данных |
| MinIO | latest | Объектное хранилище (S3) |
| PostgreSQL | 16 | Аналитическое хранилище |
| Python | 3.13 | Язык DAG-ов |

## 📊 Pipeline

1. **MinIO** — хранит исходный CSV с банковскими данными (10,000 кредитов)
2. **Kafka** — получает сигнал о новом файле (`loan-signals` topic)
3. **Airflow DAG 1** (`loans_signal_to_kafka`) — отправляет сигнал в Kafka
4. **Airflow DAG 2** (`loans_spark_to_postgres`) — читает сигнал, запускает PySpark
5. **PySpark** — читает CSV из MinIO, трансформирует данные, считает аналитику
6. **PostgreSQL** — хранит результаты в 3 таблицах

## 📁 Структура проекта
airflow-project/

├── dags/

│   ├── loans_signal_to_kafka.py    # DAG 1: сигнал в Kafka

│   ├── loans_spark_to_postgres.py  # DAG 2: Spark обработка

│   ├── minio_to_kafka_dag.py       # DAG: MinIO → Kafka

│   └── kafka_to_postgres_dag.py    # DAG: Kafka → PostgreSQL

├── docker-compose.yaml             # Airflow + PostgreSQL + MinIO

└── README.md
kafka-test/

├── docker-compose.yml              # Kafka + Zookeeper

├── producer.py                     # Тестовый Producer

└── consumer.py                     # Тестовый Consumer
## 🗄️ Таблицы PostgreSQL

```sql
loans              -- все кредиты (10,000 записей)
risk_by_industry   -- риск дефолта по отраслям
risk_by_region     -- риск дефолта по регионам
```

## 🚀 Запуск

### 1. Kafka
```bash
cd kafka-test
docker-compose up -d
docker network connect airflow-project_default kafka
docker network connect airflow-project_default zookeeper
```

### 2. Airflow + MinIO + PostgreSQL
```bash
cd airflow-project
docker-compose up -d
```

### 3. Таблицы PostgreSQL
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

### 4. Загрузить данные в MinIO
```bash
python3 -c "
import boto3
s3 = boto3.client('s3', endpoint_url='http://localhost:9001',
    aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin')
s3.create_bucket(Bucket='loan-data')
s3.upload_file('train_public.csv', 'loan-data', 'train_public.csv')
print('Done!')
"
```

### 5. Запустить pipeline в Airflow UI
Открой http://localhost:8080

1. ▶️ Запусти `loans_signal_to_kafka`
2. ▶️ Запусти `loans_spark_to_postgres`

## 🌐 Веб-интерфейсы

| Сервис | URL | Логин |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin/admin |
| MinIO | http://localhost:9002 | minioadmin/minioadmin |

## ⚠️ Примечание

Данные (`train_public.csv`) не включены в репозиторий по соображениям безопасности.
