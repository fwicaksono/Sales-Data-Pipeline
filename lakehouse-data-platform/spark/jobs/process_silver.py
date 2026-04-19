import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace

def main():
    parser = argparse.ArgumentParser(description='Refine Bronze Layer to Silver')
    parser.add_argument('--table_name', required=True, help='Name of the target table')
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName(f"SilverRefinement_{args.table_name}") \
        .getOrCreate()

    try:
        df_bronze = spark.read.format("iceberg").load(f"lakehouse.bronze.raw_{args.table_name}")
    except Exception as e:
        print(f"Bronze table for {args.table_name} not found. Ensure raw ingestion succeeded.")
        raise e

    if args.table_name == "orders":
        # The orders table might have comma as a decimal separator in some string columns
        # Convert numeric representations explicitly with regex_replace
        df_clean = df_bronze.dropDuplicates(["row_id"])
        
        cols_to_cast = ["sales", "discount", "profit"]
        for c in cols_to_cast:
            if c in df_clean.columns:
                df_clean = df_clean.withColumn(
                    c, regexp_replace(col(c), ",", ".").cast("double")
                )
        
        df_refined = df_clean.fillna({"quantity": 0, "sales": 0.0}) \
                             .filter(col("order_id").isNotNull())
        unique_key = "row_id"
    
    elif args.table_name == "customers":
        df_clean = df_bronze.dropDuplicates(["customer_id"])
        df_refined = df_clean.filter(col("customer_id").isNotNull())
        unique_key = "customer_id"
        
    elif args.table_name == "products":
        df_clean = df_bronze.dropDuplicates(["product_id"])
        df_refined = df_clean.filter(col("product_id").isNotNull())
        unique_key = "product_id"
        
    elif args.table_name == "location":
        df_clean = df_bronze.dropDuplicates(["postal_code"])
        df_refined = df_clean.filter(col("postal_code").isNotNull())
        unique_key = "postal_code"

    else:
        df_refined = df_bronze.dropDuplicates()
        unique_key = df_refined.columns[0] # Fallback to first column as dummy key

    silver_table_name = f"lakehouse.silver.refined_{args.table_name}"
    
    if not spark.catalog.tableExists(silver_table_name):
        df_refined.writeTo(silver_table_name).create()
    else:
        df_refined.createOrReplaceTempView("updates")
        
        merge_sql = f"""
        MERGE INTO {silver_table_name} t
        USING updates s
        ON t.{unique_key} = s.{unique_key}
        WHEN MATCHED THEN
          UPDATE SET *
        WHEN NOT MATCHED THEN
          INSERT *
        """
        spark.sql(merge_sql)

if __name__ == "__main__":
    main()
