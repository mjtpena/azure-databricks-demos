# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Read/Write Operations with Unity Catalog
# MAGIC 
# MAGIC This notebook demonstrates various read/write patterns using Unity Catalog managed tables.
# MAGIC 
# MAGIC **Note:** This notebook uses Unity Catalog managed tables which store data in the workspace's managed storage.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *
from datetime import datetime, timedelta
import random

# Use the workspace default catalog
catalog_name = "dbw_adbxdemo_001"
schema_name = "adls_demo_sales"

spark.sql(f"USE CATALOG {catalog_name}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
spark.sql(f"USE SCHEMA {schema_name}")

print(f"✅ Using catalog: {catalog_name}, schema: {schema_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Managed Tables

# COMMAND ----------

# Drop existing tables if they exist (for clean re-run)
spark.sql("DROP TABLE IF EXISTS customers")
spark.sql("DROP TABLE IF EXISTS customers_processed")
spark.sql("DROP TABLE IF EXISTS orders")

# Create managed table with sample customer data
spark.sql("""
CREATE TABLE customers (
    customer_id INT,
    name STRING,
    email STRING,
    city STRING,
    tier STRING,
    created_at TIMESTAMP
) USING DELTA
""")

# Insert sample data
spark.sql("""
INSERT INTO customers VALUES
    (1, 'Customer_1', 'customer1@example.com', 'Sydney', 'Gold', current_timestamp()),
    (2, 'Customer_2', 'customer2@example.com', 'Melbourne', 'Silver', current_timestamp()),
    (3, 'Customer_3', 'customer3@example.com', 'Brisbane', 'Bronze', current_timestamp()),
    (4, 'Customer_4', 'customer4@example.com', 'Perth', 'Gold', current_timestamp()),
    (5, 'Customer_5', 'customer5@example.com', 'Adelaide', 'Silver', current_timestamp())
""")

print("✅ Created managed table 'customers' with sample data")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View the table
# MAGIC SELECT * FROM customers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write More Data Using DataFrame API

# COMMAND ----------

# Generate more customer data
def generate_customers(n=100):
    data = []
    for i in range(6, n + 6):
        data.append((
            i,
            f"Customer_{i}",
            f"customer_{i}@example.com",
            random.choice(["Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide"]),
            random.choice(["Gold", "Silver", "Bronze"]),
            datetime.now() - timedelta(days=random.randint(1, 365))
        ))
    return data

schema = StructType([
    StructField("customer_id", IntegerType(), False),
    StructField("name", StringType(), False),
    StructField("email", StringType(), False),
    StructField("city", StringType(), False),
    StructField("tier", StringType(), False),
    StructField("created_at", TimestampType(), False),
])

df_new_customers = spark.createDataFrame(generate_customers(), schema)

# Append to existing table
df_new_customers.write.mode("append").saveAsTable("customers")
print(f"✅ Appended {df_new_customers.count()} customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check total count by city and tier
# MAGIC SELECT city, tier, COUNT(*) as count 
# MAGIC FROM customers 
# MAGIC GROUP BY city, tier 
# MAGIC ORDER BY count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Processed Table with Transformations

# COMMAND ----------

# Read and transform data
df_processed = spark.table("customers") \
    .withColumn("processed_at", current_timestamp()) \
    .withColumn("tier_code", 
                when(col("tier") == "Gold", 1)
                .when(col("tier") == "Silver", 2)
                .otherwise(3))

# Create processed table
df_processed.write.mode("overwrite").saveAsTable("customers_processed")
print(f"✅ Created processed table with {df_processed.count()} records")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify processed table
# MAGIC DESCRIBE EXTENDED customers_processed

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Orders Table for Joins

# COMMAND ----------

# Generate order data
def generate_orders(n=500):
    import builtins
    data = []
    for i in range(1, n + 1):
        data.append((
            i,
            random.randint(1, 105),  # customer_id
            random.choice(["Laptop", "Phone", "Tablet", "Monitor", "Keyboard"]),
            random.randint(1, 5),
            builtins.round(random.uniform(50, 2000), 2),
            datetime.now() - timedelta(days=random.randint(1, 90))
        ))
    return data

order_schema = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("product", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("total_amount", DoubleType(), False),
    StructField("order_date", TimestampType(), False),
])

df_orders = spark.createDataFrame(generate_orders(), order_schema)
df_orders.write.mode("overwrite").saveAsTable("orders")
print(f"✅ Created orders table with {df_orders.count()} records")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View orders
# MAGIC SELECT * FROM orders LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## Join Operations

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Customer order summary
# MAGIC SELECT 
# MAGIC     c.customer_id,
# MAGIC     c.name,
# MAGIC     c.city,
# MAGIC     c.tier,
# MAGIC     COUNT(o.order_id) as total_orders,
# MAGIC     SUM(o.total_amount) as total_spent
# MAGIC FROM customers c
# MAGIC LEFT JOIN orders o ON c.customer_id = o.customer_id
# MAGIC GROUP BY c.customer_id, c.name, c.city, c.tier
# MAGIC HAVING total_orders > 0
# MAGIC ORDER BY total_spent DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Table Features

# COMMAND ----------

# MAGIC %md
# MAGIC ### MERGE (Upsert) Operation

# COMMAND ----------

from delta.tables import DeltaTable

# Create update data
updates_data = [
    (1, "Customer_1_Updated", "updated@example.com", "Sydney", "Platinum", datetime.now()),
    (9999, "New_Customer", "new@example.com", "Perth", "Bronze", datetime.now()),
]

df_updates = spark.createDataFrame(updates_data, schema)

# Perform MERGE
delta_table = DeltaTable.forName(spark, "customers")

delta_table.alias("target") \
    .merge(df_updates.alias("source"), "target.customer_id = source.customer_id") \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()

print("✅ MERGE operation completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify updates
# MAGIC SELECT * FROM customers WHERE customer_id IN (1, 9999)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Time Travel

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View table history
# MAGIC DESCRIBE HISTORY customers

# COMMAND ----------

# Read previous version
history_df = spark.sql("DESCRIBE HISTORY customers")
latest_version = int(history_df.select("version").first()[0])

if latest_version > 0:
    df_version_0 = spark.read.format("delta").option("versionAsOf", 0).table("customers")
    df_current = spark.table("customers")
    print(f"Version 0 count: {df_version_0.count()}")
    print(f"Current version ({latest_version}) count: {df_current.count()}")
else:
    print("Only one version exists")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC | Table | Type | Description |
# MAGIC |-------|------|-------------|
# MAGIC | customers | Managed Delta | Customer master data |
# MAGIC | customers_processed | Managed Delta | Enriched customer data |
# MAGIC | orders | Managed Delta | Order transactions |
# MAGIC 
# MAGIC **Key Features Demonstrated:**
# MAGIC - Unity Catalog managed tables
# MAGIC - Delta Lake format for ACID transactions
# MAGIC - DataFrame API for data manipulation
# MAGIC - MERGE (upsert) operations
# MAGIC - Time travel queries
# MAGIC - SQL analytics

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Final summary
# MAGIC SELECT 
# MAGIC     'customers' as table_name, COUNT(*) as record_count FROM customers
# MAGIC UNION ALL
# MAGIC SELECT 'customers_processed', COUNT(*) FROM customers_processed
# MAGIC UNION ALL
# MAGIC SELECT 'orders', COUNT(*) FROM orders
