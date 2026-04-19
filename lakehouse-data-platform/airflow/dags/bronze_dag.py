from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'bronze_dag',
    default_args=default_args,
    description='Ingests raw monthly CSV files into Bronze Iceberg tables',
    schedule_interval='@monthly',
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 4, 1),
    catchup=True,
    tags=['lakehouse', 'bronze'],
) as dag:

    # Define tables that are incremented monthly
    monthly_tables = ['customers', 'orders', 'products']
    month_suffix = "{{ logical_date.strftime('%m') }}"
    
    # Common Spark config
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

    # Location is static, run unconditionally
    ingest_location = SparkSubmitOperator(
        task_id='ingest_location_bronze',
        application='/opt/airflow/spark/jobs/ingest_bronze.py',
        conn_id='spark_default',
        name='bronze_location',
        application_args=[
            '--table_name', 'location', 
            '--file_path', '/opt/airflow/data/dataset/location/Location.csv',
            '--delimiter', ';'
        ],
        conf=spark_conf
    )

    for table in monthly_tables:
        file_path = f'/opt/airflow/data/dataset/{table}/{table}_2023_{month_suffix}.csv'
        
        sensor = FileSensor(
            task_id=f'wait_for_{table}',
            filepath=file_path,
            fs_conn_id='fs_default', 
            poke_interval=300,
            timeout=86400,
            mode='reschedule'
        )

        ingest = SparkSubmitOperator(
            task_id=f'ingest_{table}_bronze',
            application='/opt/airflow/spark/jobs/ingest_bronze.py',
            conn_id='spark_default',
            name=f'bronze_{table}',
            application_args=[
                '--table_name', table, 
                '--file_path', file_path,
                '--delimiter', ','
            ],
            conf=spark_conf
        )

        sensor >> ingest
