# Airflow ETL Project

ETL pipeline с использованием Apache Airflow, MinIO (S3), PostgreSQL.

## Стек
- Apache Airflow 3.2.2
- MinIO (S3-совместимое хранилище)
- PostgreSQL 16
- Docker / Docker Compose
- Python (boto3, pandas, psycopg2)

## DAGs
- `my_first_dag.py` — первый учебный DAG
- `etl_minio_postgres.py` — ETL: MinIO → PySpark → PostgreSQL
