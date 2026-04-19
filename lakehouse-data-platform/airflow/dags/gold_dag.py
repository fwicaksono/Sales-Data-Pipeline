from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'gold_dag',
    default_args=default_args,
    description='Builds Gold Star Schema from Silver Iceberg tables',
    schedule_interval='@monthly',
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 4, 1),
    catchup=True,
    tags=['lakehouse', 'gold'],
) as dag:

    # Wait for the entire Silver DAG to complete (DAG-level, not task-level)
    wait_for_silver = ExternalTaskSensor(
        task_id='wait_for_silver',
        external_dag_id='silver_dag',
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

    run_gold = SparkSubmitOperator(
        task_id='run_gold_transformations',
        application='/opt/airflow/spark/jobs/process_gold.py',
        conn_id='spark_default',
        name='gold_transformations',
        conf=spark_conf
    )

    wait_for_silver >> run_gold
