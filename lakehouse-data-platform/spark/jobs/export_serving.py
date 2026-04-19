from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("ExportToServing") \
        .getOrCreate()

    # JDBC connection properties
    db_url = "jdbc:postgresql://postgres:5432/serving"
    properties = {
        "user": "airflow",
        "password": "airflow",
        "driver": "org.postgresql.Driver"
    }

    # Export all Gold tables to PostgreSQL
    gold_tables = {
        "lakehouse.gold.fact_orders": "fact_orders",
        "lakehouse.gold.dim_customers": "dim_customers",
        "lakehouse.gold.dim_products": "dim_products",
        "lakehouse.gold.dim_location": "dim_location",
    }

    for iceberg_table, pg_table in gold_tables.items():
        try:
            df = spark.read.format("iceberg").load(iceberg_table)
            df.write.jdbc(
                url=db_url,
                table=pg_table,
                mode="overwrite",
                properties=properties
            )
            print(f"Exported {iceberg_table} -> PostgreSQL {pg_table} ({df.count()} rows)")
        except Exception as e:
            print(f"Warning: Could not export {iceberg_table}: {e}")

    print("Serving layer export complete!")

if __name__ == "__main__":
    main()
