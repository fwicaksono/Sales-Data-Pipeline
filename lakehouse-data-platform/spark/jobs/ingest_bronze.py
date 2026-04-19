import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit

def main():
    parser = argparse.ArgumentParser(description='Ingest to Bronze Layer')
    parser.add_argument('--table_name', required=True, help='Name of the target table (e.g., customers, orders, products)')
    parser.add_argument('--file_path', required=True, help='Path to the input CSV')
    parser.add_argument('--delimiter', default=',', help='CSV column delimiter')
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName(f"BronzeIngestion_{args.table_name}") \
        .getOrCreate()

    df = spark.read.option("header", "true") \
        .option("inferSchema", "true") \
        .option("delimiter", args.delimiter) \
        .csv(args.file_path)

    # Clean columns: rename spaces to underscores and lowercase for Iceberg compatibility
    df_clean_cols = df
    for col_name in df.columns:
        clean_name = col_name.replace(" ", "_").replace("-", "_").replace("/", "_").lower()
        df_clean_cols = df_clean_cols.withColumnRenamed(col_name, clean_name)

    # Add ingestion metadata
    df_raw = df_clean_cols.withColumn("ingested_at", current_timestamp()) \
                          .withColumn("source_file", input_file_name()) \
                          .withColumn("bronze_table", lit(args.table_name))

    # Write to Bronze Iceberg table (creates table on first run, appends on subsequent)
    table_name = f"lakehouse.bronze.raw_{args.table_name}"

    if spark.catalog.tableExists(table_name):
        df_raw.writeTo(table_name).append()
    else:
        df_raw.writeTo(table_name).create()

if __name__ == "__main__":
    main()
