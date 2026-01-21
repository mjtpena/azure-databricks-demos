# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Setup ADLS Gen2 Connection
# MAGIC 
# MAGIC This notebook demonstrates how to connect Azure Databricks to Azure Data Lake Storage Gen2 using Unity Catalog.
# MAGIC 
# MAGIC **Note:** Unity Catalog enabled workspaces require Storage Credentials and External Locations for secure access to cloud storage.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Get Configuration from Secrets

# COMMAND ----------

# Get credentials from Databricks secrets
storage_account_name = dbutils.secrets.get(scope="adls-secrets", key="storage-account-name")
client_id = dbutils.secrets.get(scope="adls-secrets", key="client-id")
client_secret = dbutils.secrets.get(scope="adls-secrets", key="client-secret")
tenant_id = dbutils.secrets.get(scope="adls-secrets", key="tenant-id")

print(f"✅ Retrieved configuration for storage account: {storage_account_name}")
print(f"   Tenant ID: {tenant_id}")
print(f"   Client ID: {client_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create Storage Credential (Unity Catalog)
# MAGIC 
# MAGIC Run this cell to create a storage credential. You need **CREATE STORAGE CREDENTIAL** privilege on the metastore.

# COMMAND ----------

# Create storage credential using SQL
try:
    spark.sql(f"""
    CREATE STORAGE CREDENTIAL IF NOT EXISTS adls_sp_credential
    WITH (AZURE_SERVICE_PRINCIPAL (
        DIRECTORY_ID = '{tenant_id}',
        APPLICATION_ID = '{client_id}',
        CLIENT_SECRET = '{client_secret}'
    ))
    COMMENT 'Service Principal credential for ADLS Gen2 access'
    """)
    print("✅ Storage credential 'adls_sp_credential' created or already exists")
except Exception as e:
    if "already exists" in str(e).lower() or "RESOURCE_ALREADY_EXISTS" in str(e):
        print("ℹ️  Storage credential 'adls_sp_credential' already exists")
    else:
        print(f"❌ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create External Locations
# MAGIC 
# MAGIC Create external locations for each container (raw, processed, curated).

# COMMAND ----------

# Create external locations for each container
containers = ["raw", "processed", "curated"]

for container in containers:
    url = f"abfss://{container}@{storage_account_name}.dfs.core.windows.net/"
    location_name = f"adls_{container}_location"
    
    try:
        spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS {location_name}
        URL '{url}'
        WITH (STORAGE CREDENTIAL adls_sp_credential)
        COMMENT 'External location for {container} container'
        """)
        print(f"✅ External location '{location_name}' created for {url}")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"ℹ️  External location '{location_name}' already exists")
        else:
            print(f"❌ Error creating '{location_name}': {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Verify External Locations

# COMMAND ----------

# MAGIC %sql
# MAGIC -- List all external locations
# MAGIC SHOW EXTERNAL LOCATIONS

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Grant Permissions (Optional)
# MAGIC 
# MAGIC If you need other users to access the external locations:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Grant read/write access to all users (uncomment to run)
# MAGIC -- GRANT READ FILES, WRITE FILES ON EXTERNAL LOCATION adls_raw_location TO `account users`;
# MAGIC -- GRANT READ FILES, WRITE FILES ON EXTERNAL LOCATION adls_processed_location TO `account users`;
# MAGIC -- GRANT READ FILES, WRITE FILES ON EXTERNAL LOCATION adls_curated_location TO `account users`;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Connection Using External Location

# COMMAND ----------

# Test connection via Unity Catalog external location
# The external location handles authentication automatically
try:
    raw_url = f"abfss://raw@{storage_account_name}.dfs.core.windows.net/"
    files = spark.sql(f"LIST '{raw_url}'").collect()
    print(f"✅ Successfully connected to raw container via external location")
    print(f"   Items found: {len(files)}")
except Exception as e:
    print(f"ℹ️  Container is empty or external location needs time to propagate")
    print(f"   Note: {str(e)[:200]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC Setup complete! The following Unity Catalog objects were created:
# MAGIC 
# MAGIC | Object Type | Name | Purpose |
# MAGIC |-------------|------|---------|
# MAGIC | Storage Credential | `adls_sp_credential` | Service Principal authentication |
# MAGIC | External Location | `adls_raw_location` | Access to raw container |
# MAGIC | External Location | `adls_processed_location` | Access to processed container |
# MAGIC | External Location | `adls_curated_location` | Access to curated container |
# MAGIC 
# MAGIC **Next Steps:**
# MAGIC - Run `02-read-write-operations.py` to test read/write operations
# MAGIC - Run `03-medallion-architecture.py` to implement the medallion pattern 
# MAGIC Next steps:
# MAGIC - Run `02-read-write-operations.py` for more advanced operations
# MAGIC - Run `03-medallion-architecture.py` to implement the medallion pattern
