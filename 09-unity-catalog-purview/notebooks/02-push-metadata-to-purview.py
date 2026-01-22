# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Push Metadata to Purview
# MAGIC 
# MAGIC This notebook demonstrates how to push Unity Catalog metadata to Microsoft Purview.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

%pip install azure-identity azure-purview-catalog pyapacheatlas
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Clients

# COMMAND ----------

from azure.identity import ClientSecretCredential
from azure.purview.catalog import PurviewCatalogClient
from pyapacheatlas.auth import ServicePrincipalAuthentication
from pyapacheatlas.core import PurviewClient, AtlasEntity, AtlasProcess
from pyapacheatlas.core.util import GuidTracker
import json

# Get credentials
purview_account_name = dbutils.secrets.get(scope="microsoft-purview", key="account-name")
purview_endpoint = dbutils.secrets.get(scope="microsoft-purview", key="endpoint")
client_id = dbutils.secrets.get(scope="microsoft-purview", key="client-id")
client_secret = dbutils.secrets.get(scope="microsoft-purview", key="client-secret")
tenant_id = dbutils.secrets.get(scope="microsoft-purview", key="tenant-id")

# Initialize PyApacheAtlas
auth = ServicePrincipalAuthentication(
    tenant_id=tenant_id,
    client_id=client_id,
    client_secret=client_secret
)

atlas_client = PurviewClient(
    account_name=purview_account_name,
    authentication=auth
)

# GUID tracker for new entities
guid_tracker = GuidTracker()

print("✅ Clients initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get Unity Catalog Metadata

# COMMAND ----------

# List catalogs
catalogs = spark.sql("SHOW CATALOGS").collect()
print("Unity Catalogs:")
for cat in catalogs:
    print(f"  - {cat.catalog}")

# COMMAND ----------

# Get catalog details - use workspace catalog
catalog_name = "dbw_adbxdemo_001"  # Workspace catalog

# List schemas in catalog
schemas = spark.sql(f"SHOW SCHEMAS IN {catalog_name}").collect()
print(f"\nSchemas in '{catalog_name}':")
for schema in schemas:
    print(f"  - {schema.databaseName}")

# COMMAND ----------

# Get tables in a schema
schema_name = "default"

tables = spark.sql(f"SHOW TABLES IN {catalog_name}.{schema_name}").collect()
print(f"\nTables in '{catalog_name}.{schema_name}':")
for table in tables:
    print(f"  - {table.tableName}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Collect Table Metadata

# COMMAND ----------

def get_table_metadata(catalog, schema, table):
    """Get comprehensive metadata for a table"""
    
    full_name = f"{catalog}.{schema}.{table}"
    
    # Get table details
    table_info = spark.sql(f"DESCRIBE TABLE EXTENDED {full_name}").collect()
    
    # Parse table properties
    metadata = {
        "name": table,
        "qualified_name": full_name,
        "catalog": catalog,
        "schema": schema,
        "columns": [],
        "properties": {}
    }
    
    in_properties = False
    for row in table_info:
        col_name = row.col_name.strip() if row.col_name else ""
        data_type = row.data_type.strip() if row.data_type else ""
        comment = row.comment.strip() if row.comment else ""
        
        if col_name == "# Detailed Table Information":
            in_properties = True
            continue
        
        if not in_properties and col_name and not col_name.startswith("#"):
            metadata["columns"].append({
                "name": col_name,
                "data_type": data_type,
                "comment": comment
            })
        
        if in_properties and col_name:
            if col_name == "Location":
                metadata["location"] = data_type
            elif col_name == "Provider":
                metadata["format"] = data_type
            elif col_name == "Owner":
                metadata["owner"] = data_type
            elif col_name == "Created Time":
                metadata["created_time"] = data_type
    
    return metadata

# Test with a table
if tables:
    table_name = tables[0].tableName
    metadata = get_table_metadata(catalog_name, schema_name, table_name)
    print(f"Metadata for {metadata['qualified_name']}:")
    print(json.dumps(metadata, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Purview Entities from Unity Catalog

# COMMAND ----------

def create_table_entity(metadata, collection_name):
    """Create a Purview entity from table metadata"""
    
    # Create table entity - using databricks_table type which exists in Purview
    table_entity = AtlasEntity(
        name=metadata["name"],
        typeName="databricks_table",
        qualified_name=f"databricks://{metadata['qualified_name']}",
        guid=guid_tracker.get_guid(),
        attributes={
            "description": f"Unity Catalog table: {metadata['qualified_name']} | Catalog: {metadata['catalog']} | Schema: {metadata['schema']} | Format: {metadata.get('format', 'delta')}"
        }
    )
    
    return table_entity

def create_column_entities(metadata, table_guid):
    """Create column entities for a table - note: columns are typically part of table schema, not separate entities"""
    
    # For simplicity, we'll skip creating separate column entities
    # In a real scenario, you'd create custom types or use azure_sql_column if available
    columns = []
    return columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## Push Metadata to Purview Using Apache Atlas API

# COMMAND ----------

def push_table_to_purview(metadata, collection_name="root"):
    """Push table metadata to Purview"""
    
    # Create table entity
    table_entity = create_table_entity(metadata, collection_name)
    
    # Create column entities
    column_entities = create_column_entities(metadata, table_entity.guid)
    
    # Combine all entities
    all_entities = [table_entity] + column_entities
    
    # Upload to Purview
    try:
        results = atlas_client.upload_entities(all_entities)
        print(f"✅ Uploaded {len(all_entities)} entities to Purview")
        return results
    except Exception as e:
        print(f"❌ Error uploading to Purview: {e}")
        return None

# Example: Push a table
# result = push_table_to_purview(metadata, "databricks-collection")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch Upload All Tables

# COMMAND ----------

def sync_all_tables_to_purview(catalog, schema, collection_name="root"):
    """Sync all tables from a schema to Purview"""
    
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
    
    results = []
    for table in tables:
        table_name = table.tableName
        
        # Skip temporary tables
        if table.isTemporary:
            continue
        
        try:
            metadata = get_table_metadata(catalog, schema, table_name)
            result = push_table_to_purview(metadata, collection_name)
            results.append({
                "table": f"{catalog}.{schema}.{table_name}",
                "status": "success" if result else "failed"
            })
        except Exception as e:
            results.append({
                "table": f"{catalog}.{schema}.{table_name}",
                "status": "error",
                "message": str(e)
            })
    
    return results

# Sync all tables to Purview
print(f"Syncing tables from {catalog_name}.{schema_name} to Purview...")
sync_results = sync_all_tables_to_purview(catalog_name, schema_name)
print("\nSync Results:")
for r in sync_results:
    print(f"  {r['table']}: {r['status']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Custom Type Definitions (Optional)

# COMMAND ----------

def create_databricks_type_definitions():
    """Create custom type definitions for Databricks assets"""
    
    # Unity Catalog type definition
    unity_catalog_typedef = {
        "entityDefs": [
            {
                "name": "databricks_unity_catalog",
                "superTypes": ["DataSet"],
                "description": "Azure Databricks Unity Catalog",
                "attributeDefs": [
                    {
                        "name": "workspace_url",
                        "typeName": "string",
                        "isOptional": True,
                        "cardinality": "SINGLE"
                    },
                    {
                        "name": "metastore_id",
                        "typeName": "string",
                        "isOptional": True,
                        "cardinality": "SINGLE"
                    }
                ]
            },
            {
                "name": "databricks_unity_schema",
                "superTypes": ["DataSet"],
                "description": "Azure Databricks Unity Catalog Schema",
                "attributeDefs": [
                    {
                        "name": "catalog_name",
                        "typeName": "string",
                        "isOptional": False,
                        "cardinality": "SINGLE"
                    }
                ]
            },
            {
                "name": "databricks_unity_table",
                "superTypes": ["DataSet"],
                "description": "Azure Databricks Unity Catalog Table",
                "attributeDefs": [
                    {
                        "name": "catalog_name",
                        "typeName": "string",
                        "isOptional": False,
                        "cardinality": "SINGLE"
                    },
                    {
                        "name": "schema_name",
                        "typeName": "string",
                        "isOptional": False,
                        "cardinality": "SINGLE"
                    },
                    {
                        "name": "table_type",
                        "typeName": "string",
                        "isOptional": True,
                        "cardinality": "SINGLE"
                    },
                    {
                        "name": "storage_location",
                        "typeName": "string",
                        "isOptional": True,
                        "cardinality": "SINGLE"
                    },
                    {
                        "name": "data_source_format",
                        "typeName": "string",
                        "isOptional": True,
                        "cardinality": "SINGLE"
                    }
                ]
            }
        ]
    }
    
    # Upload type definitions
    try:
        result = atlas_client.upload_typedefs(unity_catalog_typedef)
        print("✅ Custom type definitions created")
        return result
    except Exception as e:
        print(f"❌ Error creating types: {e}")
        return None

# Uncomment to create custom types
# create_databricks_type_definitions()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Assets in Purview

# COMMAND ----------

def search_purview_assets(query, entity_type=None, limit=10):
    """Search for assets in Purview"""
    
    credential = ClientSecretCredential(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret
    )
    
    catalog_client = PurviewCatalogClient(
        endpoint=purview_endpoint,
        credential=credential
    )
    
    body = {
        "keywords": query,
        "limit": limit
    }
    
    if entity_type:
        body["filter"] = {"entityType": entity_type}
    
    results = catalog_client.discovery.query(body)
    
    return results

# Search for uploaded assets
print("\nSearching for Databricks assets in Purview...")
results = search_purview_assets("databricks")
print("Databricks assets in Purview:")
for item in results.get("value", []):
    print(f"  - {item.get('name')}: {item.get('qualifiedName')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Retrieved Unity Catalog metadata  
# MAGIC ✅ Created helper functions for metadata extraction  
# MAGIC ✅ Built Purview entity creation logic  
# MAGIC ✅ Implemented batch sync functionality  
# MAGIC ✅ Created custom type definitions (optional)
