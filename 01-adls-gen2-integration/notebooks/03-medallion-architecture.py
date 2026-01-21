# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Medallion Architecture Implementation
# MAGIC 
# MAGIC This notebook implements the Bronze → Silver → Gold medallion architecture pattern using Unity Catalog managed tables.
# MAGIC 
# MAGIC ```
# MAGIC ┌─────────────┐      ┌─────────────┐      ┌─────────────┐
# MAGIC │   BRONZE    │ ──►  │   SILVER    │ ──►  │    GOLD     │
# MAGIC │  Raw Data   │      │  Cleansed   │      │  Business   │
# MAGIC │             │      │  Validated  │      │  Aggregates │
# MAGIC └─────────────┘      └─────────────┘      └─────────────┘
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
import random

# Use the workspace catalog
catalog_name = "dbw_adbxdemo_001"

spark.sql(f"USE CATALOG {catalog_name}")

# Create schemas for each layer
spark.sql("CREATE SCHEMA IF NOT EXISTS medallion_bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS medallion_silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS medallion_gold")

print(f"✅ Using catalog '{catalog_name}' with medallion_bronze, medallion_silver, medallion_gold schemas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Sample Raw Data (Simulating Source Systems)

# COMMAND ----------

# Generate raw transaction data
def generate_transactions(n=1000):
    import builtins
    products = ["Laptop", "Phone", "Tablet", "Monitor", "Keyboard", "Mouse", "Headphones", "Webcam"]
    cities = ["Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide", "Canberra", "Hobart", "Darwin"]
    
    data = []
    for i in range(n):
        # Introduce some data quality issues for Silver layer to clean
        product = random.choice(products) if random.random() > 0.02 else None  # 2% null products
        quantity = random.randint(-1, 10)  # Some negative quantities
        
        data.append((
            f"TXN-{i:06d}",
            random.randint(1, 500),
            product,
            quantity,
            builtins.round(random.uniform(10, 1000), 2),
            random.choice(cities),
            (datetime.now() - timedelta(days=random.randint(0, 90))).strftime("%Y-%m-%d %H:%M:%S"),
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ))
    return data

transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), False),
    StructField("unit_price", DoubleType(), False),
    StructField("city", StringType(), False),
    StructField("transaction_date", StringType(), False),
    StructField("ingestion_timestamp", StringType(), False)
])

df_raw = spark.createDataFrame(generate_transactions(1000), transaction_schema)
print(f"✅ Generated {df_raw.count()} raw transaction records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer - Raw Data Ingestion

# COMMAND ----------

# Add metadata columns
df_bronze = df_raw \
    .withColumn("bronze_ingestion_time", current_timestamp()) \
    .withColumn("source_file", lit("simulated_ecommerce"))

# Create Bronze table
spark.sql("USE SCHEMA medallion_bronze")

df_bronze.write.mode("overwrite").saveAsTable("transactions")
print(f"✅ Bronze layer: {df_bronze.count()} records written")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM medallion_bronze.transactions LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer - Data Cleansing & Standardization

# COMMAND ----------

# Read from Bronze and apply quality rules
df_from_bronze = spark.table("medallion_bronze.transactions")

df_silver = df_from_bronze \
    .filter(col("product").isNotNull()) \
    .filter(col("quantity") > 0) \
    .withColumn("transaction_date", to_timestamp(col("transaction_date"))) \
    .withColumn("total_amount", col("quantity") * col("unit_price")) \
    .withColumn("silver_processed_time", current_timestamp()) \
    .dropDuplicates(["transaction_id"])

# Quality metrics
bronze_count = df_from_bronze.count()
silver_count = df_silver.count()
filtered_pct = ((bronze_count - silver_count) / bronze_count) * 100

print(f"Bronze records: {bronze_count}")
print(f"Silver records: {silver_count}")
print(f"Filtered: {bronze_count - silver_count} records ({filtered_pct:.1f}%)")

# COMMAND ----------

# Write to Silver
spark.sql("USE SCHEMA medallion_silver")

df_silver.select(
    "transaction_id", "customer_id", "product", "quantity", 
    "unit_price", "city", "transaction_date", "total_amount", "silver_processed_time"
).write.mode("overwrite").saveAsTable("transactions")

print(f"✅ Silver layer: {silver_count} cleansed records written")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, COUNT(*) as transactions, SUM(total_amount) as revenue
# MAGIC FROM medallion_silver.transactions
# MAGIC GROUP BY city
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer - Business Aggregations

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Table 1: Daily Sales Summary

# COMMAND ----------

# Read from Silver
df_from_silver = spark.table("medallion_silver.transactions")

# Daily sales aggregation
df_gold_daily = df_from_silver \
    .withColumn("sale_date", to_date(col("transaction_date"))) \
    .groupBy("sale_date", "city", "product") \
    .agg(
        count("transaction_id").alias("transaction_count"),
        sum("quantity").alias("total_quantity"),
        sum("total_amount").alias("total_revenue"),
        avg("unit_price").alias("avg_unit_price")
    ) \
    .withColumn("gold_processed_time", current_timestamp())

# Write to Gold
spark.sql("USE SCHEMA medallion_gold")
df_gold_daily.write.mode("overwrite").saveAsTable("daily_sales_summary")
print("✅ Gold layer: Daily sales summary created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM medallion_gold.daily_sales_summary ORDER BY total_revenue DESC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Table 2: Customer Analytics

# COMMAND ----------

# Customer-level aggregations
df_gold_customer = df_from_silver \
    .groupBy("customer_id", "city") \
    .agg(
        count("transaction_id").alias("total_transactions"),
        sum("total_amount").alias("lifetime_value"),
        avg("total_amount").alias("avg_order_value"),
        min("transaction_date").alias("first_purchase"),
        max("transaction_date").alias("last_purchase")
    ) \
    .withColumn("customer_segment", 
                when(col("lifetime_value") >= 5000, "Premium")
                .when(col("lifetime_value") >= 1000, "Standard")
                .otherwise("Basic")) \
    .withColumn("gold_processed_time", current_timestamp())

df_gold_customer.write.mode("overwrite").saveAsTable("customer_analytics")
print("✅ Gold layer: Customer analytics created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_segment, COUNT(*) as customers, AVG(lifetime_value) as avg_ltv
# MAGIC FROM medallion_gold.customer_analytics
# MAGIC GROUP BY customer_segment
# MAGIC ORDER BY avg_ltv DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Table 3: Product Performance

# COMMAND ----------

# Product performance metrics
df_gold_product = df_from_silver \
    .groupBy("product") \
    .agg(
        count("transaction_id").alias("total_orders"),
        sum("quantity").alias("units_sold"),
        sum("total_amount").alias("total_revenue"),
        avg("unit_price").alias("avg_selling_price"),
        countDistinct("customer_id").alias("unique_customers")
    ) \
    .withColumn("gold_processed_time", current_timestamp())

df_gold_product.write.mode("overwrite").saveAsTable("product_performance")
print("✅ Gold layer: Product performance created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM medallion_gold.product_performance ORDER BY total_revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC | Layer | Schema | Table | Description |
# MAGIC |-------|--------|-------|-------------|
# MAGIC | Bronze | medallion_bronze | transactions | Raw ingested data |
# MAGIC | Silver | medallion_silver | transactions | Cleansed & validated |
# MAGIC | Gold | medallion_gold | daily_sales_summary | Daily aggregations |
# MAGIC | Gold | medallion_gold | customer_analytics | Customer metrics |
# MAGIC | Gold | medallion_gold | product_performance | Product metrics |
# MAGIC 
# MAGIC ### Benefits of Medallion Architecture:
# MAGIC 1. **Data Quality** - Progressive refinement at each layer
# MAGIC 2. **Auditability** - Full lineage from source to consumption
# MAGIC 3. **Flexibility** - Multiple Gold tables from single Silver source
# MAGIC 4. **Performance** - Optimized aggregations in Gold layer
# MAGIC 5. **Governance** - Unity Catalog for access control and lineage

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Final record counts
# MAGIC SELECT 'medallion_bronze.transactions' as table_name, COUNT(*) as records FROM medallion_bronze.transactions
# MAGIC UNION ALL
# MAGIC SELECT 'medallion_silver.transactions', COUNT(*) FROM medallion_silver.transactions
# MAGIC UNION ALL
# MAGIC SELECT 'medallion_gold.daily_sales_summary', COUNT(*) FROM medallion_gold.daily_sales_summary
# MAGIC UNION ALL
# MAGIC SELECT 'medallion_gold.customer_analytics', COUNT(*) FROM medallion_gold.customer_analytics
# MAGIC UNION ALL
# MAGIC SELECT 'medallion_gold.product_performance', COUNT(*) FROM medallion_gold.product_performance
