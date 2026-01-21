# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Data Ingestion Pipeline to Cosmos DB
# MAGIC 
# MAGIC This notebook demonstrates various patterns for ingesting data into Azure Cosmos DB from Databricks:
# MAGIC - Batch ingestion from files (CSV, JSON, Parquet)
# MAGIC - Streaming ingestion from Event Hub/Kafka
# MAGIC - ETL pipeline with data transformation
# MAGIC - Upsert (update or insert) patterns

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup & Configuration

# COMMAND ----------

# Get credentials from Databricks secrets
cosmos_endpoint = dbutils.secrets.get(scope="cosmos-secrets", key="endpoint")
cosmos_key = dbutils.secrets.get(scope="cosmos-secrets", key="key")
cosmos_database = dbutils.secrets.get(scope="cosmos-secrets", key="database")

# Base Cosmos DB configuration for OLTP operations (write)
cosmos_write_config = {
    "spark.cosmos.accountEndpoint": cosmos_endpoint,
    "spark.cosmos.accountKey": cosmos_key,
    "spark.cosmos.database": cosmos_database,
}

print(f"✅ Cosmos DB endpoint configured: {cosmos_endpoint}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 1: Batch Ingestion from CSV/JSON Files

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
import uuid

# Simulate reading from a CSV file (creating sample data)
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customerId", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
])

# Sample order data (simulating CSV import)
orders_data = [
    (str(uuid.uuid4()), "CUST001", "Surface Pro 9", 2, 1599.99, "2026-01-15", "completed"),
    (str(uuid.uuid4()), "CUST002", "iPhone 15 Pro", 1, 1199.99, "2026-01-16", "processing"),
    (str(uuid.uuid4()), "CUST001", "AirPods Pro", 3, 249.99, "2026-01-17", "shipped"),
    (str(uuid.uuid4()), "CUST003", "Galaxy S24 Ultra", 1, 1099.99, "2026-01-18", "completed"),
    (str(uuid.uuid4()), "CUST002", "iPad Pro 12.9", 1, 1099.99, "2026-01-19", "pending"),
]

df_orders = spark.createDataFrame(orders_data, schema=orders_schema)

# Add required fields for Cosmos DB
df_orders_final = df_orders \
    .withColumn("id", col("order_id")) \
    .withColumn("total_amount", col("quantity") * col("price")) \
    .withColumn("ingested_at", current_timestamp())

display(df_orders_final)

# COMMAND ----------

# Write to Cosmos DB - Batch mode with APPEND
df_orders_final.write \
    .format("cosmos.oltp") \
    .options(**cosmos_write_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.write.strategy", "ItemAppend") \
    .mode("append") \
    .save()

print("✅ Batch ingestion completed - Orders written to Cosmos DB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 2: Upsert (Update or Insert) Pattern

# COMMAND ----------

# Products data with updates
products_data = [
    {"id": "PROD001", "name": "Surface Pro 9", "category": "Laptops", "price": 1549.99, "stock": 45, "last_updated": "2026-01-20"},
    {"id": "PROD002", "name": "Surface Laptop 5", "category": "Laptops", "price": 1249.99, "stock": 80, "last_updated": "2026-01-20"},
    {"id": "PROD003", "name": "iPhone 15 Pro Max", "category": "Phones", "price": 1299.99, "stock": 120, "last_updated": "2026-01-20"},
    {"id": "PROD004", "name": "Galaxy S24 Ultra", "category": "Phones", "price": 1049.99, "stock": 90, "last_updated": "2026-01-20"},
]

df_products = spark.createDataFrame(products_data)

# Upsert to Cosmos DB - will update if id exists, insert if new
df_products.write \
    .format("cosmos.oltp") \
    .options(**cosmos_write_config) \
    .option("spark.cosmos.container", "products") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .mode("append") \
    .save()

print("✅ Upsert completed - Products updated/inserted in Cosmos DB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 3: ETL Pipeline with Transformations

# COMMAND ----------

# Simulate raw customer data from source system
raw_customers = [
    {"customer_id": "C001", "full_name": "John Smith", "email": "john.smith@email.com", "country": "Australia", "signup_date": "2024-05-10"},
    {"customer_id": "C002", "full_name": "Sarah Johnson", "email": "sarah.j@email.com", "country": "Australia", "signup_date": "2024-08-22"},
    {"customer_id": "C003", "full_name": "Michael Chen", "email": "m.chen@email.com", "country": "Singapore", "signup_date": "2025-01-05"},
    {"customer_id": "C004", "full_name": "Emma Wilson", "email": "emma.w@email.com", "country": "New Zealand", "signup_date": "2025-03-15"},
]

df_raw = spark.createDataFrame(raw_customers)

# ETL Transformations
df_transformed = df_raw \
    .withColumn("id", col("customer_id")) \
    .withColumn("region", 
        when(col("country").isin("Australia", "New Zealand"), "APAC-ANZ")
        .when(col("country") == "Singapore", "APAC-SEA")
        .otherwise("Other")
    ) \
    .withColumn("name_parts", split(col("full_name"), " ")) \
    .withColumn("first_name", col("name_parts")[0]) \
    .withColumn("last_name", col("name_parts")[1]) \
    .withColumn("email_domain", split(col("email"), "@")[1]) \
    .withColumn("processed_at", current_timestamp()) \
    .withColumn("data_source", lit("ETL_Pipeline_v1")) \
    .drop("name_parts")

display(df_transformed)

# COMMAND ----------

# Write transformed data to Cosmos DB
df_transformed.write \
    .format("cosmos.oltp") \
    .options(**cosmos_write_config) \
    .option("spark.cosmos.container", "customers") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .mode("append") \
    .save()

print("✅ ETL pipeline completed - Customers ingested to Cosmos DB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 4: Bulk Ingestion with Optimizations

# COMMAND ----------

# Configuration for bulk write operations
bulk_write_config = {
    **cosmos_write_config,
    "spark.cosmos.container": "orders",
    "spark.cosmos.write.strategy": "ItemAppend",
    "spark.cosmos.write.bulk.enabled": "true",
    "spark.cosmos.write.bulk.maxPendingOperations": "5000",
    "spark.cosmos.write.maxRetryCount": "10",
}

# Generate larger dataset for bulk insert
from pyspark.sql.functions import monotonically_increasing_id
import builtins

large_orders = []
for i in range(1000):
    large_orders.append({
        "id": f"BULK-{str(uuid.uuid4())}",
        "customerId": f"CUST{(i % 100):03d}",
        "product_name": f"Product-{i % 50}",
        "quantity": (i % 5) + 1,
        "price": builtins.round(100 + (i % 500) * 2.5, 2),
        "order_date": "2026-01-20",
        "status": ["pending", "processing", "shipped", "completed"][i % 4],
    })

df_bulk = spark.createDataFrame(large_orders)
df_bulk = df_bulk.withColumn("total_amount", col("quantity") * col("price"))

print(f"Records to insert: {df_bulk.count()}")

# COMMAND ----------

# Bulk write to Cosmos DB
df_bulk.write \
    .format("cosmos.oltp") \
    .options(**bulk_write_config) \
    .mode("append") \
    .save()

print("✅ Bulk ingestion completed - 1000 orders written to Cosmos DB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 5: Streaming Ingestion (Structured Streaming)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Option A: Stream from Delta Lake (Change Data Capture)

# COMMAND ----------

# Create a Delta table to simulate CDC source
import uuid
delta_path = f"/tmp/demo_orders_cdc_{uuid.uuid4().hex[:8]}"
checkpoint_path = f"/tmp/cosmos_checkpoint_orders_{uuid.uuid4().hex[:8]}"

# Initial data
df_initial = spark.createDataFrame([
    {"id": f"STREAM{uuid.uuid4().hex[:8]}", "customerId": "CUST001", "product": "Laptop", "amount": 999.99, "status": "new"},
])
df_initial.write.format("delta").mode("overwrite").save(delta_path)
print(f"✅ Delta source table created at: {delta_path}")

# COMMAND ----------

# Streaming read from Delta table with CDC
# (In production, this would be continuous)
streaming_config = {
    **cosmos_write_config,
    "spark.cosmos.container": "orders",
    "spark.cosmos.write.strategy": "ItemOverwrite",
}

try:
    # Read as stream from Delta
    df_stream = spark.readStream \
        .format("delta") \
        .option("skipChangeCommits", "true") \
        .load(delta_path)

    # Transform and write to Cosmos DB as stream
    query = df_stream \
        .withColumn("ingested_at", current_timestamp()) \
        .writeStream \
        .format("cosmos.oltp") \
        .options(**streaming_config) \
        .option("checkpointLocation", checkpoint_path) \
        .outputMode("append") \
        .start()

    # Let it run for a few seconds then stop (for demo purposes)
    import time
    time.sleep(10)
    query.stop()

    print("✅ Streaming ingestion demo completed")
except Exception as e:
    print(f"⚠️ Streaming ingestion not available or failed: {str(e)[:200]}")
    print("Note: This is expected in some environments. Batch ingestion patterns above work correctly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Ingested Data

# COMMAND ----------

# Read back from Cosmos DB to verify
for container in ["products", "orders", "customers"]:
    df = spark.read \
        .format("cosmos.oltp") \
        .options(**cosmos_write_config) \
        .option("spark.cosmos.container", container) \
        .option("spark.cosmos.read.inferSchema.enabled", "true") \
        .load()
    
    print(f"✅ {container}: {df.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC This notebook demonstrated the following ingestion patterns:
# MAGIC 
# MAGIC | Pattern | Use Case | Strategy |
# MAGIC |---------|----------|----------|
# MAGIC | Batch Append | New records only | `ItemAppend` |
# MAGIC | Upsert | Update existing or insert new | `ItemOverwrite` |
# MAGIC | ETL Pipeline | Transform before loading | Custom transformations |
# MAGIC | Bulk Ingestion | Large datasets | Bulk write enabled |
# MAGIC | Streaming | Real-time ingestion | Structured Streaming |
# MAGIC 
# MAGIC ### Best Practices:
# MAGIC - Always set appropriate partition key for even distribution
# MAGIC - Use bulk writes for large datasets (>1000 records)
# MAGIC - Implement retry logic for transient failures
# MAGIC - Monitor RU consumption during ingestion
