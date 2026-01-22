# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - AI Foundry Integration
# MAGIC 
# MAGIC This notebook demonstrates advanced Azure AI Foundry integration patterns with Databricks.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

%pip install openai>=1.0.0 --quiet
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Azure OpenAI Client

# COMMAND ----------

from openai import AzureOpenAI
import json

# Get credentials from Databricks secrets
endpoint = dbutils.secrets.get(scope="azure-openai", key="endpoint")
api_key = dbutils.secrets.get(scope="azure-openai", key="api-key")

client = AzureOpenAI(
    azure_endpoint=endpoint,
    api_key=api_key,
    api_version="2024-02-15-preview"
)

print("✅ Azure OpenAI client initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function Calling with Azure OpenAI
# MAGIC 
# MAGIC Azure AI Foundry supports function calling for tool use scenarios.

# COMMAND ----------

# Define tools/functions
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
                    }
                },
                "required": ["customer_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_status",
            "description": "Get the status of an order",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "The order ID"
                    }
                },
                "required": ["order_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "run_sql_query",
            "description": "Execute a SQL query on the data warehouse",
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

# Test function calling
response = client.chat.completions.create(
    model="gpt-4o",
    messages=[
        {"role": "user", "content": "What is the status of order ORD-12345?"}
    ],
    tools=tools,
    tool_choice="auto"
)

print("Model Response:")
if response.choices and len(response.choices) > 0:
    print(response.choices[0].message)

    if response.choices[0].message.tool_calls:
        for tool_call in response.choices[0].message.tool_calls:
            print(f"\nFunction to call: {tool_call.function.name}")
            print(f"Arguments: {tool_call.function.arguments}")
else:
    print("No response choices returned")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Implement Function Handlers

# COMMAND ----------

def get_customer_info(customer_id):
    """Simulated customer lookup"""
    customers = {
        "CUST-001": {"name": "John Smith", "email": "john@example.com", "tier": "Gold"},
        "CUST-002": {"name": "Jane Doe", "email": "jane@example.com", "tier": "Silver"}
    }
    return customers.get(customer_id, {"error": "Customer not found"})

def get_order_status(order_id):
    """Simulated order status lookup"""
    orders = {
        "ORD-12345": {"status": "Shipped", "tracking": "1Z999AA10123456784"},
        "ORD-67890": {"status": "Processing", "estimated_delivery": "2024-02-15"}
    }
    return orders.get(order_id, {"error": "Order not found"})

def run_sql_query(query):
    """Execute SQL query safely"""
    # In production, validate and execute against actual data
    return {"result": f"Executed query: {query[:50]}..."}

# Function router
function_handlers = {
    "get_customer_info": get_customer_info,
    "get_order_status": get_order_status,
    "run_sql_query": run_sql_query
}

def execute_function(function_name, arguments):
    """Execute a function by name"""
    if function_name in function_handlers:
        args = json.loads(arguments)
        return function_handlers[function_name](**args)
    return {"error": f"Unknown function: {function_name}"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Complete Conversation with Function Calls

# COMMAND ----------

def chat_with_tools(user_message):
    """Complete chat with tool use"""
    messages = [
        {"role": "system", "content": "You are a helpful customer service assistant. Use the available tools to help customers."},
        {"role": "user", "content": user_message}
    ]
    
    # First API call
    response = client.chat.completions.create(
        model="gpt-4o",
        messages=messages,
        tools=tools,
        tool_choice="auto"
    )
    
    assistant_message = response.choices[0].message
    
    # Check if tools were called
    if assistant_message.tool_calls:
        messages.append(assistant_message)
        
        # Execute each tool call
        for tool_call in assistant_message.tool_calls:
            function_name = tool_call.function.name
            arguments = tool_call.function.arguments
            
            # Execute function
            result = execute_function(function_name, arguments)
            
            # Add function result to messages
            messages.append({
                "role": "tool",
                "tool_call_id": tool_call.id,
                "content": json.dumps(result)
            })
        
        # Get final response
        final_response = client.chat.completions.create(
            model="gpt-4o",
            messages=messages,
            tools=tools
        )
        
        return final_response.choices[0].message.content
    
    return assistant_message.content

# Test the complete flow
result = chat_with_tools("What is the status of order ORD-12345?")
print("Assistant:", result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Responses

# COMMAND ----------

def stream_response(prompt, model="gpt-4o"):
    """Stream response tokens"""
    print("Streaming response:")
    print("-" * 50)
    
    stream = client.chat.completions.create(
        model=model,
        messages=[{"role": "user", "content": prompt}],
        stream=True,
        max_tokens=500
    )
    
    full_response = ""
    for chunk in stream:
        if chunk.choices and len(chunk.choices) > 0 and chunk.choices[0].delta.content:
            content = chunk.choices[0].delta.content
            print(content, end="", flush=True)
            full_response += content
    
    print("\n" + "-" * 50)
    return full_response

# Test streaming
response = stream_response("Explain the medallion architecture in data lakes.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch Processing with Azure OpenAI

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor
import time

def process_text(text_item):
    """Process a single text item"""
    text_id, text = text_item
    response = client.chat.completions.create(
        model="gpt-4o-mini",  # Faster for batch
        messages=[
            {"role": "system", "content": "Analyze the sentiment and extract key topics. Return as JSON."},
            {"role": "user", "content": text}
        ],
        max_tokens=200
    )
    return text_id, response.choices[0].message.content

# Sample data for batch processing
texts = [
    ("T001", "The new product launch was a huge success with record sales."),
    ("T002", "Customer complained about delayed shipping and poor packaging."),
    ("T003", "Team collaboration improved after implementing new tools."),
    ("T004", "Budget constraints may impact Q4 project delivery."),
    ("T005", "Outstanding customer feedback on support team responsiveness.")
]

# Process in parallel
start_time = time.time()
with ThreadPoolExecutor(max_workers=3) as executor:
    results = list(executor.map(process_text, texts))
    
elapsed = time.time() - start_time

print(f"Processed {len(texts)} items in {elapsed:.2f} seconds\n")
for text_id, result in results:
    print(f"{text_id}:")
    print(result)
    print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Integration with Spark DataFrames

# COMMAND ----------

from pyspark.sql.functions import udf, col
from pyspark.sql.types import StringType
import json

# Create sample DataFrame
data = [
    (1, "Great product, fast delivery!", "support@example.com"),
    (2, "Product arrived damaged, need refund", "angry@example.com"),
    (3, "How do I track my order?", "customer@example.com"),
    (4, "Thanks for the excellent service", "happy@example.com"),
    (5, "Worst experience ever, never again", "unhappy@example.com")
]

df = spark.createDataFrame(data, ["ticket_id", "message", "email"])
display(df)

# COMMAND ----------

# Process with Pandas UDF for better performance
# Note: We need to create the client inside the UDF to avoid serialization issues
from pyspark.sql.functions import pandas_udf
import pandas as pd

# Broadcast the credentials (these are simple strings that can be serialized)
endpoint_bc = spark.sparkContext.broadcast(dbutils.secrets.get(scope="azure-openai", key="endpoint"))
api_key_bc = spark.sparkContext.broadcast(dbutils.secrets.get(scope="azure-openai", key="api-key"))

@pandas_udf(StringType())
def classify_sentiment(texts: pd.Series) -> pd.Series:
    """Classify sentiment for a batch of texts"""
    from openai import AzureOpenAI
    
    # Create client inside UDF to avoid serialization issues
    local_client = AzureOpenAI(
        azure_endpoint=endpoint_bc.value,
        api_key=api_key_bc.value,
        api_version="2024-02-15-preview"
    )
    
    results = []
    
    for text in texts:
        try:
            response = local_client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "Classify the sentiment as: Positive, Negative, or Neutral. Return only the classification."},
                    {"role": "user", "content": text}
                ],
                max_tokens=10,
                temperature=0
            )
            results.append(response.choices[0].message.content.strip())
        except Exception as e:
            results.append("Error")
    
    return pd.Series(results)

# Apply UDF
df_with_sentiment = df.withColumn("sentiment", classify_sentiment(col("message")))
display(df_with_sentiment)

# COMMAND ----------

# MAGIC %md
# MAGIC ## JSON Mode for Structured Output

# COMMAND ----------

def extract_structured_data(text):
    """Extract structured data using JSON mode"""
    response = client.chat.completions.create(
        model="gpt-4o",
        messages=[
            {
                "role": "system", 
                "content": """Extract information from the text and return as JSON with this structure:
                {
                    "intent": "string",
                    "urgency": "low|medium|high",
                    "entities": ["array", "of", "entities"],
                    "suggested_action": "string"
                }"""
            },
            {"role": "user", "content": text}
        ],
        response_format={"type": "json_object"},
        max_tokens=200
    )
    
    return json.loads(response.choices[0].message.content)

# Test structured extraction
test_messages = [
    "My order hasn't arrived and it's been 2 weeks! I need this urgently for a wedding.",
    "Can you tell me more about your premium subscription options?",
    "The app crashes every time I try to checkout. Fix this immediately!"
]

for msg in test_messages:
    result = extract_structured_data(msg)
    print(f"Message: {msg}")
    print(f"Extracted: {json.dumps(result, indent=2)}\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building a Simple RAG Pipeline with Azure OpenAI

# COMMAND ----------

# Simple RAG implementation using pure OpenAI (no langchain dependency)

# Sample knowledge base documents
knowledge_base = [
    {"id": 1, "content": "Azure Databricks provides a unified analytics platform for big data and AI workloads. It combines the best of Databricks and Azure."},
    {"id": 2, "content": "Delta Lake is an open-source storage layer that brings ACID transactions to Apache Spark. It provides reliability and performance."},
    {"id": 3, "content": "Unity Catalog provides centralized governance for data and AI across Databricks workspaces. It enables fine-grained access control."},
    {"id": 4, "content": "MLflow is an open-source platform for managing the machine learning lifecycle including experimentation, reproducibility, and deployment."},
    {"id": 5, "content": "Databricks SQL allows you to run SQL queries directly on your data lake with high performance and low latency."},
    {"id": 6, "content": "Photon is a vectorized query engine that accelerates Spark SQL and DataFrame operations by up to 12x."}
]

def get_embedding(text):
    """Get embedding for text using Azure OpenAI"""
    response = client.embeddings.create(
        model="text-embedding-ada-002",
        input=text
    )
    return response.data[0].embedding

def cosine_similarity(vec1, vec2):
    """Calculate cosine similarity between two vectors"""
    import math
    dot_product = sum(a * b for a, b in zip(vec1, vec2))
    magnitude1 = math.sqrt(sum(a * a for a in vec1))
    magnitude2 = math.sqrt(sum(b * b for b in vec2))
    if magnitude1 == 0 or magnitude2 == 0:
        return 0
    return dot_product / (magnitude1 * magnitude2)

# Create embeddings for knowledge base
print("Creating embeddings for knowledge base...")
for doc in knowledge_base:
    doc["embedding"] = get_embedding(doc["content"])
print(f"✅ Created embeddings for {len(knowledge_base)} documents")

# COMMAND ----------

def retrieve_relevant_docs(query, top_k=3):
    """Retrieve most relevant documents for a query"""
    query_embedding = get_embedding(query)
    
    # Calculate similarities
    similarities = []
    for doc in knowledge_base:
        similarity = cosine_similarity(query_embedding, doc["embedding"])
        similarities.append((doc, similarity))
    
    # Sort by similarity and return top_k
    similarities.sort(key=lambda x: x[1], reverse=True)
    return [doc for doc, _ in similarities[:top_k]]

def rag_query(question):
    """Answer question using RAG"""
    # Retrieve relevant documents
    relevant_docs = retrieve_relevant_docs(question, top_k=3)
    context = "\n\n".join([doc["content"] for doc in relevant_docs])
    
    # Generate answer using context
    response = client.chat.completions.create(
        model="gpt-4o",
        messages=[
            {"role": "system", "content": f"Answer the question based on the following context. If the answer is not in the context, say so.\n\nContext:\n{context}"},
            {"role": "user", "content": question}
        ],
        max_tokens=200
    )
    
    return response.choices[0].message.content

# Test RAG
questions = [
    "What is Delta Lake?",
    "How can I run SQL queries in Databricks?",
    "What does Photon do?"
]

for question in questions:
    answer = rag_query(question)
    print(f"Q: {question}")
    print(f"A: {answer}\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Implemented function calling with tool use  
# MAGIC ✅ Created streaming response handler  
# MAGIC ✅ Built batch processing pipeline  
# MAGIC ✅ Integrated with Spark DataFrames using UDFs  
# MAGIC ✅ Implemented JSON mode for structured output  
# MAGIC ✅ Built RAG pipeline with Azure OpenAI embeddings
