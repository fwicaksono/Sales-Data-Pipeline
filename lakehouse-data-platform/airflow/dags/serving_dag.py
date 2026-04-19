from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 1,
}

with DAG(
    'serving_dag',
    default_args=default_args,
    description='Exports Gold Data to PostgreSQL serving layer',
    schedule_interval='@monthly',
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 4, 1),
    catchup=True,
    tags=['lakehouse', 'serving', 'postgres'],
) as dag:

    # Wait for the entire Gold DAG to complete (DAG-level)
    wait_for_gold = ExternalTaskSensor(
        task_id='wait_for_gold',
        external_dag_id='gold_dag',
        allowed_states=['success'],
        failed_states=['failed'],
        mode='reschedule'
    )

    export_to_postgres = SparkSubmitOperator(
        task_id='export_to_postgres',
        application='/opt/airflow/spark/jobs/export_serving.py',
        conn_id='spark_default',
        name='serve_postgres',
        jars='/opt/airflow/spark/jars/postgresql-42.2.18.jar',
        conf={
            'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
            'spark.hadoop.fs.s3a.access.key': 'admin',
            'spark.hadoop.fs.s3a.secret.key': 'password123',
            'spark.hadoop.fs.s3a.path.style.access': 'true',
            'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
            'spark.sql.catalog.lakehouse': 'org.apache.iceberg.spark.SparkCatalog',
            'spark.sql.catalog.lakehouse.type': 'hadoop',
            'spark.sql.catalog.lakehouse.warehouse': 's3a://lakehouse/warehouse'
        }
    )

    wait_for_gold >> export_to_postgres
