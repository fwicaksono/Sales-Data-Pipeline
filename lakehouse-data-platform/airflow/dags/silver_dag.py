from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'silver_dag',
    default_args=default_args,
    description='Refines Bronze data into Silver Iceberg tables for all mapped entities',
    schedule_interval='@monthly',
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 4, 1),
    catchup=True,
    tags=['lakehouse', 'silver'],
) as dag:

    tables = ['customers', 'orders', 'products', 'location']
    
    # Wait for Bronze DAG execution corresponding to the same logical_date to succeed
    wait_for_bronze_task = ExternalTaskSensor(
        task_id='wait_for_bronze_dag',
        external_dag_id='bronze_dag',
        allowed_states=['success'],
        failed_states=['failed'],
        mode='reschedule'
    )

    spark_conf = {
        'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
        'spark.hadoop.fs.s3a.access.key': 'admin',
        'spark.hadoop.fs.s3a.secret.key': 'password123',
        'spark.hadoop.fs.s3a.path.style.access': 'true',
        'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
        'spark.sql.catalog.lakehouse': 'org.apache.iceberg.spark.SparkCatalog',
        'spark.sql.catalog.lakehouse.type': 'hadoop',
        'spark.sql.catalog.lakehouse.warehouse': 's3a://lakehouse/warehouse'
    }

    for table in tables:
        process_silver = SparkSubmitOperator(
            task_id=f'process_silver_{table}',
            application='/opt/airflow/spark/jobs/process_silver.py',
            conn_id='spark_default',
            name=f'silver_refinement_{table}',
            application_args=['--table_name', table],
            conf=spark_conf
        )

        wait_for_bronze_task >> process_silver
