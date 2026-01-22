# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - External Model Endpoints (Azure OpenAI)
# MAGIC 
# MAGIC This notebook shows how to connect Azure Databricks to Azure OpenAI for chat completion.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

# Install OpenAI SDK
%pip install openai>=1.0.0 mlflow
dbutils.library.restartPython()

# COMMAND ----------

from openai import AzureOpenAI
import os

# Get credentials from Databricks secrets
# Requires: secrets scope with Azure OpenAI credentials
azure_endpoint = dbutils.secrets.get(scope="azure-openai", key="endpoint")
api_key = dbutils.secrets.get(scope="azure-openai", key="api-key")
api_version = "2024-02-15-preview"

# Initialize Azure OpenAI client
client = AzureOpenAI(
    azure_endpoint=azure_endpoint,
    api_key=api_key,
    api_version=api_version
)

print("✅ Azure OpenAI client initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Chat Completion

# COMMAND ----------

# Simple chat completion
response = client.chat.completions.create(
    model="gpt-4o",  # Your deployment name (gpt-4o, gpt-4o-mini)
    messages=[
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "What is Microsoft Fabric?"}
    ],
    max_tokens=500,
    temperature=0.7
)

print("Response:")
print(response.choices[0].message.content)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Using GPT-4 Turbo with JSON Mode

# COMMAND ----------

# JSON mode for structured output
response = client.chat.completions.create(
    model="gpt-4o",  # Using gpt-4o which supports JSON mode
    response_format={"type": "json_object"},
    messages=[
        {"role": "system", "content": "You are an API that returns JSON. Extract information from text."},
        {"role": "user", "content": """Extract entities from this text as JSON:
        
        "Microsoft announced Azure Databricks integration with Fabric at Build 2024. 
        The new features will be available in Q3 2024."
        
        Return: {company, product, event, date, features_availability}"""}
    ],
    max_tokens=300,
    temperature=0
)

print("JSON Output:")
print(response.choices[0].message.content)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Responses

# COMMAND ----------

# Stream response for better UX
stream = client.chat.completions.create(
    model="gpt-4o",
    messages=[
        {"role": "system", "content": "You are a technical writer."},
        {"role": "user", "content": "Write a brief introduction to Azure Databricks Vector Search."}
    ],
    max_tokens=300,
    temperature=0.7,
    stream=True
)

print("Streaming Response:")
for chunk in stream:
    if chunk.choices and len(chunk.choices) > 0 and chunk.choices[0].delta.content is not None:
        print(chunk.choices[0].delta.content, end="")
print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function Calling

# COMMAND ----------

import json

# Define available functions
tools = [
    {
        "type": "function",
        "function": {
            "name": "get_customer_info",
            "description": "Get customer information from the database",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_id": {
                        "type": "string",
                        "description": "The customer ID"
                    },
                    "fields": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Fields to retrieve (name, email, orders, etc.)"
                    }
                },
                "required": ["customer_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "run_sql_query",
            "description": "Run a SQL query on the database",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "The SQL query to execute"
                    }
                },
                "required": ["query"]
            }
        }
    }
]

# Chat with function calling
response = client.chat.completions.create(
    model="gpt-4o",
    messages=[
        {"role": "system", "content": "You are a data assistant that helps users query customer data."},
        {"role": "user", "content": "Get the email and order count for customer CUST001"}
    ],
    tools=tools,
    tool_choice="auto"
)

# Check if function was called
message = response.choices[0].message
if message.tool_calls:
    for tool_call in message.tool_calls:
        print(f"Function called: {tool_call.function.name}")
        print(f"Arguments: {tool_call.function.arguments}")
else:
    print(f"Direct response: {message.content}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create External Model Endpoint in Databricks

# COMMAND ----------

import mlflow.deployments

# Create an external model endpoint for Azure OpenAI
client_mlflow = mlflow.deployments.get_deploy_client("databricks")

# Note: This creates an endpoint that proxies to Azure OpenAI
# Run this once to set up the endpoint

endpoint_config = {
    "name": "azure-openai-gpt4",
    "config": {
        "served_entities": [
            {
                "external_model": {
                    "name": "gpt-4",
                    "provider": "azure_openai",
                    "azure_openai_config": {
                        "azure_api_base": azure_endpoint,
                        "azure_api_version": api_version,
                        "azure_deployment_name": "gpt-4"
                    }
                }
            }
        ]
    }
}

# Uncomment to create endpoint:
# client_mlflow.create_endpoint(**endpoint_config)
print("Endpoint configuration ready (uncomment to create)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Use External Endpoint via MLflow

# COMMAND ----------

# Once endpoint is created, use it via MLflow
try:
    response = client_mlflow.predict(
        endpoint="azure-openai-gpt4",
        inputs={
            "messages": [
                {"role": "system", "content": "You are a helpful assistant."},
                {"role": "user", "content": "Explain Databricks Unity Catalog in one paragraph."}
            ],
            "max_tokens": 200,
            "temperature": 0.5
        }
    )
    print("MLflow Endpoint Response:")
    print(response["choices"][0]["message"]["content"])
except Exception as e:
    print(f"Note: External endpoint not configured. Error: {e}")
    print("This is expected if you haven't created the endpoint yet.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Embedding Models

# COMMAND ----------

# Generate embeddings with Azure OpenAI
text = "Azure Databricks is a data analytics platform optimized for Azure."

embedding_response = client.embeddings.create(
    model="text-embedding-ada-002",  # Your embedding deployment name
    input=text
)

embedding = embedding_response.data[0].embedding
print(f"Embedding dimensions: {len(embedding)}")
print(f"First 10 values: {embedding[:10]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cost Management

# COMMAND ----------

# Track token usage
def chat_with_usage(messages, model="gpt-4o"):
    """Chat and return usage statistics"""
    response = client.chat.completions.create(
        model=model,
        messages=messages,
        max_tokens=200
    )
    
    return {
        "response": response.choices[0].message.content,
        "prompt_tokens": response.usage.prompt_tokens,
        "completion_tokens": response.usage.completion_tokens,
        "total_tokens": response.usage.total_tokens
    }

result = chat_with_usage([
    {"role": "user", "content": "What is Delta Lake?"}
])

print(f"Response: {result['response'][:200]}...")
print(f"\nToken Usage:")
print(f"  Prompt tokens: {result['prompt_tokens']}")
print(f"  Completion tokens: {result['completion_tokens']}")
print(f"  Total tokens: {result['total_tokens']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC This notebook demonstrated:
# MAGIC 1. Direct Azure OpenAI integration
# MAGIC 2. JSON mode for structured outputs
# MAGIC 3. Streaming responses
# MAGIC 4. Function calling
# MAGIC 5. Creating external model endpoints
# MAGIC 6. Embedding generation
# MAGIC 7. Token usage tracking
