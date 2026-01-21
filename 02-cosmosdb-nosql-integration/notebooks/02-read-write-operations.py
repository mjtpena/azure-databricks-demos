# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Cosmos DB Read/Write Operations
# MAGIC 
# MAGIC This notebook demonstrates various read/write patterns with Azure Cosmos DB.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
import uuid
from datetime import datetime, timedelta
import random

# Get credentials
cosmos_endpoint = dbutils.secrets.get(scope="cosmos-secrets", key="endpoint")
cosmos_key = dbutils.secrets.get(scope="cosmos-secrets", key="key")
cosmos_database = dbutils.secrets.get(scope="cosmos-secrets", key="database")

cosmos_config = {
    "spark.cosmos.accountEndpoint": cosmos_endpoint,
    "spark.cosmos.accountKey": cosmos_key,
    "spark.cosmos.database": cosmos_database,
}

print("✅ Configuration loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Sample Customers

# COMMAND ----------

# Generate customer data
def generate_customers(n=100):
    import builtins
    regions = ["APAC", "EMEA", "Americas"]
    data = []
    for i in range(n):
        data.append({
            "id": str(uuid.uuid4()),
            "customerId": f"CUST{i:05d}",
            "name": f"Customer {i}",
            "email": f"customer{i}@example.com",
            "region": random.choice(regions),
            "tier": random.choice(["Gold", "Silver", "Bronze"]),
            "createdAt": (datetime.now() - timedelta(days=random.randint(1, 365))).isoformat(),
            "totalOrders": random.randint(0, 50),
            "lifetimeValue": builtins.round(random.uniform(100, 10000), 2)
        })
    return data

df_customers = spark.createDataFrame(generate_customers())

# Write to Cosmos DB
df_customers.write \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "customers") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .mode("append") \
    .save()

print(f"✅ Created {df_customers.count()} customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Sample Orders

# COMMAND ----------

# Generate order data
def generate_orders(n=500):
    products = ["Surface Pro 9", "Surface Laptop 5", "iPhone 15 Pro", "Galaxy S24 Ultra", "iPad Pro 12.9"]
    statuses = ["Pending", "Processing", "Shipped", "Delivered", "Cancelled"]
    
    import builtins
    data = []
    for i in range(n):
        order_date = datetime.now() - timedelta(days=random.randint(0, 90))
        data.append({
            "id": str(uuid.uuid4()),
            "orderId": f"ORD{i:08d}",
            "customerId": f"CUST{random.randint(0, 99):05d}",
            "product": random.choice(products),
            "quantity": random.randint(1, 5),
            "unitPrice": builtins.round(random.uniform(100, 2000), 2),
            "status": random.choice(statuses),
            "orderDate": order_date.isoformat(),
            "shippingAddress": {
                "street": f"{random.randint(1, 999)} Main St",
                "city": random.choice(["Sydney", "Melbourne", "Brisbane"]),
                "country": "Australia",
                "postalCode": f"{random.randint(1000, 9999)}"
            }
        })
    return data

df_orders = spark.createDataFrame(generate_orders())

# Write to Cosmos DB
df_orders.write \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .option("spark.cosmos.write.bulk.enabled", "true") \
    .mode("append") \
    .save()

print(f"✅ Created {df_orders.count()} orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Operations

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read All Documents

# COMMAND ----------

df_all_orders = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.read.inferSchema.enabled", "true") \
    .load()

print(f"Total orders: {df_all_orders.count()}")
display(df_all_orders.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read with Custom Query (Predicate Pushdown)

# COMMAND ----------

# Read only delivered orders
df_delivered = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.read.inferSchema.enabled", "true") \
    .option("spark.cosmos.read.customQuery", 
            "SELECT * FROM c WHERE c.status = 'Delivered'") \
    .load()

print(f"Delivered orders: {df_delivered.count()}")
display(df_delivered.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read with Specific Fields

# COMMAND ----------

# Read only specific fields
df_summary = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.read.customQuery", 
            "SELECT c.orderId, c.customerId, c.product, c.quantity, c.unitPrice, c.status FROM c") \
    .load()

display(df_summary.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation Queries

# COMMAND ----------

# Read all customers
df_customers_read = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "customers") \
    .option("spark.cosmos.read.inferSchema.enabled", "true") \
    .load()

# Customer distribution by region and tier
df_customer_stats = df_customers_read \
    .groupBy("region", "tier") \
    .agg(
        count("*").alias("customer_count"),
        avg("lifetimeValue").alias("avg_lifetime_value"),
        sum("totalOrders").alias("total_orders")
    ) \
    .orderBy("region", "tier")

display(df_customer_stats)

# COMMAND ----------

# Order statistics by product
df_order_stats = df_all_orders \
    .groupBy("product", "status") \
    .agg(
        count("*").alias("order_count"),
        sum("quantity").alias("total_quantity"),
        avg("unitPrice").alias("avg_price")
    ) \
    .orderBy("product", "status")

display(df_order_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update Operations

# COMMAND ----------

# Read specific customer
df_single_customer = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "customers") \
    .option("spark.cosmos.read.customQuery", 
            "SELECT * FROM c WHERE c.customerId = 'CUST00001'") \
    .load()

display(df_single_customer)

# COMMAND ----------

# Update customer tier
df_updated = df_single_customer.withColumn("tier", lit("Platinum"))

df_updated.write \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "customers") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .mode("append") \
    .save()

print("✅ Customer updated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete Operations

# COMMAND ----------

# Note: Cosmos DB Spark connector doesn't support direct deletes
# You need to use the Cosmos DB SDK or mark records as deleted

# Example: Soft delete by adding a deleted flag
df_to_delete = spark.read \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.read.customQuery", 
            "SELECT * FROM c WHERE c.status = 'Cancelled' OFFSET 0 LIMIT 5") \
    .load()

df_soft_deleted = df_to_delete.withColumn("isDeleted", lit(True))

df_soft_deleted.write \
    .format("cosmos.oltp") \
    .options(**cosmos_config) \
    .option("spark.cosmos.container", "orders") \
    .option("spark.cosmos.write.strategy", "ItemOverwrite") \
    .mode("append") \
    .save()

print("✅ Soft delete completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performance Tips
# MAGIC 
# MAGIC 1. **Use Bulk Operations** - Enable `spark.cosmos.write.bulk.enabled` for large writes
# MAGIC 2. **Predicate Pushdown** - Use custom queries to filter at source
# MAGIC 3. **Partition Key** - Always include partition key in queries
# MAGIC 4. **Parallelism** - Adjust `spark.cosmos.read.partitioning.strategy`
# MAGIC 5. **RU Budget** - Monitor and adjust throughput settings
