# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Lineage and Classification
# MAGIC 
# MAGIC This notebook demonstrates lineage tracking and classification management with Microsoft Purview.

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

# Initialize clients
credential = ClientSecretCredential(
    tenant_id=tenant_id,
    client_id=client_id,
    client_secret=client_secret
)

catalog_client = PurviewCatalogClient(
    endpoint=purview_endpoint,
    credential=credential
)

auth = ServicePrincipalAuthentication(
    tenant_id=tenant_id,
    client_id=client_id,
    client_secret=client_secret
)

atlas_client = PurviewClient(
    account_name=purview_account_name,
    authentication=auth
)

guid_tracker = GuidTracker()

print("✅ Clients initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Sample Tables for Lineage Demo

# COMMAND ----------

# MAGIC %sql
# MAGIC -- First, create the schema in the workspace catalog
# MAGIC CREATE SCHEMA IF NOT EXISTS dbw_adbxdemo_001.lineage_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create source table
# MAGIC CREATE TABLE IF NOT EXISTS dbw_adbxdemo_001.lineage_demo.raw_sales (
# MAGIC     transaction_id STRING,
# MAGIC     customer_id STRING,
# MAGIC     product_id STRING,
# MAGIC     quantity INT,
# MAGIC     unit_price DECIMAL(10,2),
# MAGIC     transaction_date DATE
# MAGIC )
# MAGIC USING DELTA;
# MAGIC 
# MAGIC -- Insert sample data
# MAGIC INSERT INTO dbw_adbxdemo_001.lineage_demo.raw_sales VALUES
# MAGIC     ('T001', 'C001', 'P001', 2, 29.99, '2024-01-15'),
# MAGIC     ('T002', 'C002', 'P002', 1, 49.99, '2024-01-15'),
# MAGIC     ('T003', 'C001', 'P003', 3, 19.99, '2024-01-16');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create transformed table (Bronze to Silver)
# MAGIC CREATE TABLE IF NOT EXISTS dbw_adbxdemo_001.lineage_demo.clean_sales AS
# MAGIC SELECT 
# MAGIC     transaction_id,
# MAGIC     customer_id,
# MAGIC     product_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     quantity * unit_price AS total_amount,
# MAGIC     transaction_date
# MAGIC FROM dbw_adbxdemo_001.lineage_demo.raw_sales
# MAGIC WHERE quantity > 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create aggregated table (Silver to Gold)
# MAGIC CREATE TABLE IF NOT EXISTS dbw_adbxdemo_001.lineage_demo.sales_summary AS
# MAGIC SELECT 
# MAGIC     customer_id,
# MAGIC     COUNT(*) AS transaction_count,
# MAGIC     SUM(total_amount) AS total_revenue,
# MAGIC     AVG(total_amount) AS avg_transaction_value
# MAGIC FROM dbw_adbxdemo_001.lineage_demo.clean_sales
# MAGIC GROUP BY customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Lineage in Purview

# COMMAND ----------

def create_lineage_entry(
    source_qualified_name,
    target_qualified_name,
    process_name,
    process_type="Process"
):
    """Create a lineage entry between source and target"""
    
    # Create source entity reference - use databricks_table type
    source_entity = AtlasEntity(
        name=source_qualified_name.split(".")[-1],
        typeName="databricks_table",
        qualified_name=f"databricks://{source_qualified_name}",
        guid=guid_tracker.get_guid()
    )
    
    # Create target entity reference
    target_entity = AtlasEntity(
        name=target_qualified_name.split(".")[-1],
        typeName="databricks_table",
        qualified_name=f"databricks://{target_qualified_name}",
        guid=guid_tracker.get_guid()
    )
    
    # Create process (transformation)
    process_entity = AtlasProcess(
        name=process_name,
        typeName=process_type,
        qualified_name=f"databricks://process/{process_name}",
        guid=guid_tracker.get_guid(),
        inputs=[source_entity],
        outputs=[target_entity],
        attributes={
            "description": f"Transformation from {source_qualified_name} to {target_qualified_name}"
        }
    )
    
    # Upload entities
    entities = [source_entity, target_entity, process_entity]
    
    try:
        result = atlas_client.upload_entities(entities)
        print(f"✅ Created lineage: {source_qualified_name} -> {target_qualified_name}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Create lineage for our demo tables
print("Creating lineage entries in Purview...")
create_lineage_entry(
    "dbw_adbxdemo_001.lineage_demo.raw_sales",
    "dbw_adbxdemo_001.lineage_demo.clean_sales",
    "bronze_to_silver_transform"
)

create_lineage_entry(
    "dbw_adbxdemo_001.lineage_demo.clean_sales",
    "dbw_adbxdemo_001.lineage_demo.sales_summary",
    "silver_to_gold_aggregation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column-Level Lineage

# COMMAND ----------

def create_column_lineage(
    source_table,
    source_columns,
    target_table,
    target_column,
    transformation
):
    """Create column-level lineage"""
    
    # Build column mappings
    column_mappings = []
    for src_col in source_columns:
        column_mappings.append({
            "Source": f"databricks://{source_table}#{src_col}",
            "Target": f"databricks://{target_table}#{target_column}",
            "Transformation": transformation
        })
    
    process_name = f"col_lineage_{target_table.replace('.', '_')}_{target_column}"
    
    # Create source and target entities for the process
    source_entity = AtlasEntity(
        name=source_table.split(".")[-1],
        typeName="databricks_table",
        qualified_name=f"databricks://{source_table}",
        guid=guid_tracker.get_guid()
    )
    
    target_entity = AtlasEntity(
        name=target_table.split(".")[-1],
        typeName="databricks_table",
        qualified_name=f"databricks://{target_table}",
        guid=guid_tracker.get_guid()
    )
    
    process_entity = AtlasProcess(
        name=process_name,
        typeName="Process",
        qualified_name=f"databricks://column_process/{process_name}",
        guid=guid_tracker.get_guid(),
        inputs=[source_entity],
        outputs=[target_entity],
        attributes={
            "columnMapping": json.dumps(column_mappings),
            "transformation_logic": transformation
        }
    )
    
    try:
        result = atlas_client.upload_entities([source_entity, target_entity, process_entity])
        print(f"✅ Created column lineage for {target_column}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Example: total_amount = quantity * unit_price
print("Creating column-level lineage...")
create_column_lineage(
    "dbw_adbxdemo_001.lineage_demo.raw_sales",
    ["quantity", "unit_price"],
    "dbw_adbxdemo_001.lineage_demo.clean_sales",
    "total_amount",
    "quantity * unit_price"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retrieve Lineage from Purview

# COMMAND ----------

def get_asset_lineage(qualified_name, direction="BOTH", depth=3):
    """Get lineage for an asset"""
    
    # First, find the asset GUID
    search_body = {
        "keywords": qualified_name,
        "limit": 1
    }
    
    search_results = catalog_client.discovery.query(search_body)
    
    if not search_results.get("value"):
        print(f"Asset not found: {qualified_name}")
        return None
    
    asset_guid = search_results["value"][0]["id"]
    
    # Get lineage
    lineage = catalog_client.lineage.get_lineage_graph(
        guid=asset_guid,
        direction=direction,
        depth=depth
    )
    
    return lineage

# Example: Get lineage for a table
# lineage = get_asset_lineage("databricks://main.lineage_demo.sales_summary")
# if lineage:
#     print("Lineage Graph:")
#     print(json.dumps(lineage, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classifications in Purview

# COMMAND ----------

# MAGIC %md
# MAGIC ### List Available Classifications

# COMMAND ----------

def list_classifications():
    """List available classification types"""
    
    types = atlas_client.get_all_typedefs()
    
    classifications = [t for t in types.get("classificationDefs", [])]
    
    print("Available Classifications:")
    for c in classifications[:20]:  # Show first 20
        print(f"  - {c.get('name')}: {c.get('description', 'No description')[:50]}")
    
    return classifications

print("\nListing available classifications...")
classifications = list_classifications()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apply Classification to Assets

# COMMAND ----------

def apply_classification(qualified_name, classification_name):
    """Apply a classification to an asset"""
    
    # Find asset
    search_body = {
        "keywords": qualified_name,
        "limit": 1
    }
    
    search_results = catalog_client.discovery.query(search_body)
    
    if not search_results.get("value"):
        print(f"Asset not found: {qualified_name}")
        return None
    
    asset_guid = search_results["value"][0]["id"]
    
    # Apply classification
    body = [{"typeName": classification_name}]
    
    try:
        result = catalog_client.entity.add_classifications(asset_guid, body)
        print(f"✅ Applied '{classification_name}' to {qualified_name}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Example: Apply PII classification
# apply_classification(
#     "databricks://main.lineage_demo.raw_sales",
#     "MICROSOFT.PERSONAL.IPADDRESS"  # Example built-in classification
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Custom Classification

# COMMAND ----------

def create_custom_classification(name, description, entity_types=None):
    """Create a custom classification type"""
    
    classification_def = {
        "classificationDefs": [
            {
                "name": name,
                "description": description,
                "superTypes": [],
                "entityTypes": entity_types or []
            }
        ]
    }
    
    try:
        result = atlas_client.upload_typedefs(classification_def, force_update=True)
        print(f"✅ Created classification: {name}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Create custom classifications for data quality
print("\nCreating custom classifications...")
create_custom_classification(
    "DATA_QUALITY_VERIFIED",
    "Data has passed quality checks"
)

create_custom_classification(
    "SENSITIVE_FINANCIAL_DATA",
    "Contains sensitive financial information"
)

create_custom_classification(
    "ML_TRAINING_DATA",
    "Approved for use in ML model training"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Glossary Terms

# COMMAND ----------

def list_glossary_terms():
    """List glossary terms"""
    
    try:
        glossary = catalog_client.glossary.list_glossaries()
        
        print("Glossaries:")
        for g in glossary:
            print(f"\n  📚 {g.get('name')}")
            
            # Get terms for this glossary
            terms = catalog_client.glossary.list_glossary_terms(
                glossary_guid=g.get('guid')
            )
            
            for term in terms[:5]:  # Show first 5
                print(f"     - {term.get('name')}")
        
        return glossary
    except Exception as e:
        print(f"Error: {e}")
        return None

print("\nListing glossary terms...")
list_glossary_terms()

# COMMAND ----------

def create_glossary_term(glossary_guid, term_name, definition, status="Draft"):
    """Create a glossary term"""
    
    body = {
        "name": term_name,
        "longDescription": definition,
        "status": status,
        "anchor": {
            "glossaryGuid": glossary_guid
        }
    }
    
    try:
        result = catalog_client.glossary.create_glossary_term(body)
        print(f"✅ Created glossary term: {term_name}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Example: Create terms
# create_glossary_term(
#     glossary_guid="your-glossary-guid",
#     term_name="Customer Lifetime Value",
#     definition="Total revenue expected from a customer over their relationship"
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Link Glossary Terms to Assets

# COMMAND ----------

def link_term_to_asset(term_guid, asset_guid):
    """Link a glossary term to an asset"""
    
    body = {
        "relatedObjectId": asset_guid
    }
    
    try:
        result = catalog_client.glossary.assign_term_to_entities(
            term_guid=term_guid,
            body=[body]
        )
        print(f"✅ Linked term to asset")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ## OpenLineage Integration
# MAGIC 
# MAGIC Capture lineage automatically from Databricks jobs using OpenLineage.

# COMMAND ----------

# OpenLineage configuration for Databricks
openlineage_config = """
# Add to Spark config in your cluster:
spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://{purview_account}.purview.azure.com/proxy/api/lineage/v1
spark.openlineage.transport.auth.type=apiKey
spark.openlineage.transport.auth.apiKey={api_key}
spark.openlineage.namespace=databricks-demo
"""

print("OpenLineage Configuration:")
print(openlineage_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Integration

# COMMAND ----------

def report_data_quality_to_purview(table_name, quality_metrics):
    """Report data quality metrics as Purview attributes"""
    
    # Find asset
    search_body = {
        "keywords": table_name,
        "limit": 1
    }
    
    search_results = catalog_client.discovery.query(search_body)
    
    if not search_results.get("value"):
        print(f"Asset not found: {table_name}")
        return None
    
    asset = search_results["value"][0]
    
    # Update entity with quality metrics
    entity_update = {
        "guid": asset["id"],
        "attributes": {
            "data_quality_score": quality_metrics.get("overall_score"),
            "completeness": quality_metrics.get("completeness"),
            "accuracy": quality_metrics.get("accuracy"),
            "timeliness": quality_metrics.get("timeliness"),
            "last_quality_check": quality_metrics.get("timestamp")
        }
    }
    
    try:
        result = atlas_client.upload_entities([entity_update])
        print(f"✅ Updated quality metrics for {table_name}")
        return result
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

# Example: Report quality metrics
# quality_metrics = {
#     "overall_score": 0.95,
#     "completeness": 0.98,
#     "accuracy": 0.99,
#     "timeliness": 0.90,
#     "timestamp": "2024-01-20T10:30:00Z"
# }
# 
# report_data_quality_to_purview(
#     "databricks://main.lineage_demo.clean_sales",
#     quality_metrics
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Created sample tables demonstrating data flow  
# MAGIC ✅ Built table-level lineage tracking  
# MAGIC ✅ Implemented column-level lineage  
# MAGIC ✅ Listed and applied classifications  
# MAGIC ✅ Created custom classification types  
# MAGIC ✅ Managed glossary terms  
# MAGIC ✅ Configured OpenLineage integration  
# MAGIC ✅ Integrated data quality metrics
