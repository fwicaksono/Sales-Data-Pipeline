import argparse
from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("GoldTransformation") \
        .getOrCreate()

    # Read Silver tables
    df_orders = spark.read.format("iceberg").load("lakehouse.silver.refined_orders")
    df_customers = spark.read.format("iceberg").load("lakehouse.silver.refined_customers")
    df_products = spark.read.format("iceberg").load("lakehouse.silver.refined_products")
    df_location = spark.read.format("iceberg").load("lakehouse.silver.refined_location")

    # --- Dimension Tables ---
    # dim_customers
    dim_customers = df_customers.select("customer_id", "customer_name")
    gold_table = "lakehouse.gold.dim_customers"
    if spark.catalog.tableExists(gold_table):
        dim_customers.writeTo(gold_table).overwritePartitions()
    else:
        dim_customers.writeTo(gold_table).create()

    # dim_products
    dim_products = df_products.select("product_id", "category", "sub_category", "product_name")
    gold_table = "lakehouse.gold.dim_products"
    if spark.catalog.tableExists(gold_table):
        dim_products.writeTo(gold_table).overwritePartitions()
    else:
        dim_products.writeTo(gold_table).create()

    # dim_location
    loc_columns = ["postal_code", "city", "state", "region"]
    if "country_region" in df_location.columns:
        loc_columns.append("country_region")
    dim_location = df_location.select(*loc_columns)
    if "country_region" in dim_location.columns:
        dim_location = dim_location.withColumnRenamed("country_region", "country")
    gold_table = "lakehouse.gold.dim_location"
    if spark.catalog.tableExists(gold_table):
        dim_location.writeTo(gold_table).overwritePartitions()
    else:
        dim_location.writeTo(gold_table).create()

    # --- Fact Table ---
    fact_orders = df_orders.select(
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "segment", "postal_code", "product_id",
        "sales", "quantity", "discount", "profit"
    )
    gold_table = "lakehouse.gold.fact_orders"
    if spark.catalog.tableExists(gold_table):
        # Upsert fact table
        fact_orders.createOrReplaceTempView("fact_updates")
        spark.sql(f"""
            MERGE INTO {gold_table} t
            USING fact_updates s
            ON t.row_id = s.row_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    else:
        fact_orders.writeTo(gold_table).create()

    print("Gold layer transformation complete!")

if __name__ == "__main__":
    main()
