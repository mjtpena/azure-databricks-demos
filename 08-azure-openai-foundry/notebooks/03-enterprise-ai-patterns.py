# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Enterprise AI Patterns
# MAGIC 
# MAGIC This notebook demonstrates enterprise-grade patterns for Azure OpenAI integration.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

%pip install openai>=1.0.0 tenacity pydantic>=2.0 aiohttp
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Clients

# COMMAND ----------

from openai import AzureOpenAI
import json
import time
from datetime import datetime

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
# MAGIC ## Pattern 1: Retry with Exponential Backoff
# MAGIC 
# MAGIC Handle rate limits and transient failures gracefully.

# COMMAND ----------

from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type
)
from openai import RateLimitError, APITimeoutError, APIConnectionError

@retry(
    retry=retry_if_exception_type((RateLimitError, APITimeoutError, APIConnectionError)),
    wait=wait_exponential(multiplier=1, min=1, max=60),
    stop=stop_after_attempt(5)
)
def robust_chat_completion(messages, model="gpt-4o", **kwargs):
    """Chat completion with automatic retry"""
    return client.chat.completions.create(
        model=model,
        messages=messages,
        **kwargs
    )

# Test robust completion
response = robust_chat_completion(
    messages=[{"role": "user", "content": "Hello!"}],
    max_tokens=50
)
print(response.choices[0].message.content)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 2: Request Batching and Rate Limiting

# COMMAND ----------

import asyncio
from collections import deque
from threading import Lock

class RateLimiter:
    """Token bucket rate limiter for API calls"""
    
    def __init__(self, requests_per_minute=60, tokens_per_minute=90000):
        self.rpm = requests_per_minute
        self.tpm = tokens_per_minute
        self.request_times = deque()
        self.token_counts = deque()
        self.lock = Lock()
    
    def wait_if_needed(self, estimated_tokens=1000):
        """Wait if rate limits would be exceeded"""
        with self.lock:
            now = time.time()
            
            # Clean old entries
            while self.request_times and now - self.request_times[0] > 60:
                self.request_times.popleft()
            while self.token_counts and now - self.token_counts[0][0] > 60:
                self.token_counts.popleft()
            
            # Check request limit
            if len(self.request_times) >= self.rpm:
                wait_time = 60 - (now - self.request_times[0])
                if wait_time > 0:
                    print(f"Rate limit: waiting {wait_time:.2f}s")
                    time.sleep(wait_time)
            
            # Check token limit
            total_tokens = sum(t[1] for t in self.token_counts)
            if total_tokens + estimated_tokens > self.tpm:
                wait_time = 60 - (now - self.token_counts[0][0])
                if wait_time > 0:
                    print(f"Token limit: waiting {wait_time:.2f}s")
                    time.sleep(wait_time)
            
            # Record this request
            self.request_times.append(time.time())
            self.token_counts.append((time.time(), estimated_tokens))

rate_limiter = RateLimiter(requests_per_minute=60)

def rate_limited_completion(messages, model="gpt-4o", **kwargs):
    """Completion with rate limiting"""
    rate_limiter.wait_if_needed(estimated_tokens=500)
    return robust_chat_completion(messages, model, **kwargs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 3: Response Caching

# COMMAND ----------

import hashlib

class ResponseCache:
    """Simple in-memory cache for API responses"""
    
    def __init__(self, ttl_seconds=3600):
        self.cache = {}
        self.ttl = ttl_seconds
    
    def _hash_key(self, messages, model, extra_params=None):
        """Create hash key from request parameters"""
        key_data = json.dumps({
            "messages": messages,
            "model": model,
            "params": extra_params or {}
        }, sort_keys=True)
        return hashlib.md5(key_data.encode()).hexdigest()
    
    def get(self, messages, model, extra_params=None):
        """Get cached response if available"""
        key = self._hash_key(messages, model, extra_params)
        if key in self.cache:
            entry = self.cache[key]
            if time.time() - entry["time"] < self.ttl:
                print("📦 Cache hit!")
                return entry["response"]
            else:
                del self.cache[key]
        return None
    
    def set(self, messages, model, response, extra_params=None):
        """Cache a response"""
        key = self._hash_key(messages, model, extra_params)
        self.cache[key] = {
            "response": response,
            "time": time.time()
        }
    
    def clear(self):
        """Clear the cache"""
        self.cache = {}

cache = ResponseCache(ttl_seconds=3600)

def cached_completion(messages, model="gpt-4o", use_cache=True, **kwargs):
    """Completion with caching"""
    if use_cache:
        cached = cache.get(messages, model, extra_params=kwargs if kwargs else None)
        if cached:
            return cached
    
    response = rate_limited_completion(messages, model, **kwargs)
    
    if use_cache:
        cache.set(messages, model, response, extra_params=kwargs if kwargs else None)
    
    return response

# Test caching
messages = [{"role": "user", "content": "What is 2+2?"}]

# First call - should hit API
start = time.time()
result1 = cached_completion(messages)
print(f"First call: {time.time() - start:.3f}s")

# Second call - should hit cache
start = time.time()
result2 = cached_completion(messages)
print(f"Second call: {time.time() - start:.3f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 4: Input/Output Validation with Pydantic

# COMMAND ----------

from pydantic import BaseModel, Field, validator
from typing import List, Optional
from enum import Enum

class Sentiment(str, Enum):
    POSITIVE = "positive"
    NEGATIVE = "negative"
    NEUTRAL = "neutral"

class EntityType(str, Enum):
    PERSON = "person"
    ORGANIZATION = "organization"
    LOCATION = "location"
    DATE = "date"
    PRODUCT = "product"
    EVENT = "event"
    TECHNOLOGY = "technology"
    OTHER = "other"

class ExtractedEntity(BaseModel):
    text: str
    entity_type: EntityType
    confidence: float = Field(ge=0.0, le=1.0)
    
    @validator("entity_type", pre=True)
    def normalize_entity_type(cls, v):
        """Normalize entity type to valid enum value"""
        if isinstance(v, str):
            v = v.lower().strip()
            # Map common variations to valid types
            type_map = {
                "company": "organization",
                "org": "organization",
                "place": "location",
                "city": "location",
                "time": "date",
                "datetime": "date",
                "software": "technology",
                "tech": "technology",
                "conference": "event",
                "meeting": "event"
            }
            v = type_map.get(v, v)
            # If still not valid, use 'other'
            valid_types = ["person", "organization", "location", "date", "product", "event", "technology", "other"]
            if v not in valid_types:
                v = "other"
        return v

class AnalysisRequest(BaseModel):
    text: str = Field(min_length=1, max_length=10000)
    extract_entities: bool = True
    extract_sentiment: bool = True
    language: str = "en"
    
    @validator("text")
    def clean_text(cls, v):
        return v.strip()

class AnalysisResponse(BaseModel):
    sentiment: Optional[Sentiment] = None
    sentiment_score: Optional[float] = None
    entities: List[ExtractedEntity] = []
    summary: Optional[str] = None
    processing_time_ms: int

def validated_analysis(request: AnalysisRequest) -> AnalysisResponse:
    """Perform analysis with validated input/output"""
    start_time = time.time()
    
    # Build prompt
    tasks = []
    if request.extract_sentiment:
        tasks.append("sentiment (positive/negative/neutral with confidence 0-1)")
    if request.extract_entities:
        tasks.append("entities (person/organization/location/date/product with confidence)")
    
    prompt = f"""Analyze this text and extract: {', '.join(tasks)}
    
Text: {request.text}

Return as JSON with structure:
{{
    "sentiment": "positive|negative|neutral",
    "sentiment_score": 0.0-1.0,
    "entities": [{{"text": "...", "entity_type": "person|organization|location|date|product", "confidence": 0.0-1.0}}]
}}"""
    
    response = cached_completion(
        messages=[{"role": "user", "content": prompt}],
        model="gpt-4o",
        response_format={"type": "json_object"},
        temperature=0
    )
    
    data = json.loads(response.choices[0].message.content)
    
    # Build validated response
    entities = [
        ExtractedEntity(**e) for e in data.get("entities", [])
    ]
    
    return AnalysisResponse(
        sentiment=Sentiment(data.get("sentiment", "neutral")),
        sentiment_score=data.get("sentiment_score"),
        entities=entities,
        processing_time_ms=int((time.time() - start_time) * 1000)
    )

# Test validated analysis
request = AnalysisRequest(
    text="Microsoft CEO Satya Nadella announced new AI features at Build 2024 in Seattle.",
    extract_entities=True,
    extract_sentiment=True
)

result = validated_analysis(request)
print(f"Sentiment: {result.sentiment} ({result.sentiment_score})")
print(f"Entities: {[e.dict() for e in result.entities]}")
print(f"Processing time: {result.processing_time_ms}ms")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 5: Prompt Templates and Versioning

# COMMAND ----------

from string import Template

class PromptManager:
    """Manage versioned prompt templates"""
    
    def __init__(self):
        self.templates = {}
        self.versions = {}
    
    def register(self, name: str, template: str, version: str = "1.0"):
        """Register a prompt template"""
        self.templates[name] = Template(template)
        self.versions[name] = version
    
    def render(self, name: str, **kwargs) -> str:
        """Render a template with variables"""
        if name not in self.templates:
            raise ValueError(f"Template '{name}' not found")
        return self.templates[name].safe_substitute(**kwargs)
    
    def get_version(self, name: str) -> str:
        """Get template version"""
        return self.versions.get(name, "unknown")

# Initialize prompt manager
prompts = PromptManager()

# Register templates
prompts.register(
    "summarize",
    """Summarize the following text in $max_words words or less.
Focus on: $focus_areas

Text:
$text

Summary:""",
    version="1.2"
)

prompts.register(
    "classify_ticket",
    """Classify this support ticket into one of these categories: $categories

Ticket:
$ticket_text

Return only the category name.""",
    version="2.0"
)

prompts.register(
    "sql_generation",
    """Given the following table schema:
$schema

Generate a SQL query for this request:
$request

Return only the SQL query, no explanation.""",
    version="1.5"
)

# Use templates
summary_prompt = prompts.render(
    "summarize",
    max_words=50,
    focus_areas="key metrics and outcomes",
    text="The quarterly sales report shows a 15% increase in revenue..."
)

print(f"Template version: {prompts.get_version('summarize')}")
print(f"Rendered prompt:\n{summary_prompt}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 6: Logging and Monitoring

# COMMAND ----------

import logging
from dataclasses import dataclass, asdict
from typing import Dict, Any

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("azure_openai")

@dataclass
class APICallMetrics:
    """Metrics for an API call"""
    timestamp: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    latency_ms: int
    cached: bool
    success: bool
    error: Optional[str] = None

class MetricsCollector:
    """Collect and analyze API metrics"""
    
    def __init__(self):
        self.metrics: List[APICallMetrics] = []
    
    def record(self, metric: APICallMetrics):
        """Record a metric"""
        self.metrics.append(metric)
        logger.info(f"API Call: {asdict(metric)}")
    
    def get_summary(self) -> Dict[str, Any]:
        """Get summary statistics"""
        if not self.metrics:
            return {}
        
        successful = [m for m in self.metrics if m.success]
        
        return {
            "total_calls": len(self.metrics),
            "successful_calls": len(successful),
            "error_rate": 1 - len(successful) / len(self.metrics),
            "total_tokens": sum(m.total_tokens for m in self.metrics),
            "avg_latency_ms": sum(m.latency_ms for m in successful) / len(successful) if successful else 0,
            "cache_hit_rate": sum(1 for m in self.metrics if m.cached) / len(self.metrics)
        }

metrics_collector = MetricsCollector()

def monitored_completion(messages, model="gpt-4o", **kwargs):
    """Completion with metrics collection"""
    start_time = time.time()
    cached = False
    error = None
    
    try:
        # Check cache first
        cached_response = cache.get(messages, model, extra_params=kwargs if kwargs else None)
        if cached_response:
            cached = True
            response = cached_response
        else:
            response = rate_limited_completion(messages, model, **kwargs)
            cache.set(messages, model, response, extra_params=kwargs if kwargs else None)
        
        metric = APICallMetrics(
            timestamp=datetime.now().isoformat(),
            model=model,
            prompt_tokens=response.usage.prompt_tokens if response.usage else 0,
            completion_tokens=response.usage.completion_tokens if response.usage else 0,
            total_tokens=response.usage.total_tokens if response.usage else 0,
            latency_ms=int((time.time() - start_time) * 1000),
            cached=cached,
            success=True
        )
        metrics_collector.record(metric)
        
        return response
        
    except Exception as e:
        metric = APICallMetrics(
            timestamp=datetime.now().isoformat(),
            model=model,
            prompt_tokens=0,
            completion_tokens=0,
            total_tokens=0,
            latency_ms=int((time.time() - start_time) * 1000),
            cached=False,
            success=False,
            error=str(e)
        )
        metrics_collector.record(metric)
        raise

# Test monitored completion
for i in range(3):
    response = monitored_completion(
        messages=[{"role": "user", "content": f"Count to {i+1}"}],
        max_tokens=50
    )

print("\nMetrics Summary:")
print(json.dumps(metrics_collector.get_summary(), indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 7: Content Safety and Moderation

# COMMAND ----------

class ContentModerator:
    """Content moderation for inputs and outputs"""
    
    BLOCKED_PATTERNS = [
        # Add patterns for content to block
    ]
    
    def __init__(self, client):
        self.client = client
    
    def check_input(self, text: str) -> tuple[bool, str]:
        """Check if input is safe"""
        # Check blocked patterns
        text_lower = text.lower()
        for pattern in self.BLOCKED_PATTERNS:
            if pattern in text_lower:
                return False, f"Blocked pattern detected: {pattern}"
        
        # Use LLM for content classification
        response = self.client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {
                    "role": "system",
                    "content": """Classify if this text contains any harmful, offensive, or inappropriate content.
                    Return JSON: {"safe": true/false, "reason": "explanation if not safe"}"""
                },
                {"role": "user", "content": text}
            ],
            response_format={"type": "json_object"},
            max_tokens=100
        )
        
        result = json.loads(response.choices[0].message.content)
        return result["safe"], result.get("reason", "")
    
    def sanitize_output(self, text: str) -> str:
        """Sanitize output text"""
        # Remove potential PII patterns
        import re
        
        # Email
        text = re.sub(r'\b[\w.-]+@[\w.-]+\.\w+\b', '[EMAIL]', text)
        
        # Phone (various formats)
        text = re.sub(r'\b\d{3}[-.]?\d{3}[-.]?\d{4}\b', '[PHONE]', text)
        
        # SSN
        text = re.sub(r'\b\d{3}-\d{2}-\d{4}\b', '[SSN]', text)
        
        # Credit card
        text = re.sub(r'\b\d{4}[\s-]?\d{4}[\s-]?\d{4}[\s-]?\d{4}\b', '[CREDIT_CARD]', text)
        
        return text

moderator = ContentModerator(client)

# Test moderation
test_inputs = [
    "How do I improve my code quality?",
    "Tell me about Azure Databricks features."
]

for text in test_inputs:
    is_safe, reason = moderator.check_input(text)
    print(f"Input: {text[:50]}...")
    print(f"Safe: {is_safe}, Reason: {reason or 'N/A'}\n")

# Test output sanitization
sample_output = "Contact john@example.com or call 555-123-4567 for help."
sanitized = moderator.sanitize_output(sample_output)
print(f"Original: {sample_output}")
print(f"Sanitized: {sanitized}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pattern 8: Model Router (Cost Optimization)

# COMMAND ----------

class ModelRouter:
    """Route requests to appropriate models based on complexity"""
    
    def __init__(self, client):
        self.client = client
        
        # Model configurations - use deployed model names
        self.models = {
            "simple": {
                "name": "gpt-4o-mini",  # Cost-effective for simple tasks
                "cost_per_1k_tokens": 0.002,
                "max_complexity": 0.3
            },
            "standard": {
                "name": "gpt-4o",  # Balanced performance
                "cost_per_1k_tokens": 0.015,
                "max_complexity": 0.7
            },
            "advanced": {
                "name": "gpt-4o",  # Best for complex tasks
                "cost_per_1k_tokens": 0.03,
                "max_complexity": 1.0
            }
        }
    
    def estimate_complexity(self, messages) -> float:
        """Estimate task complexity (0-1)"""
        text = " ".join(m.get("content", "") for m in messages)
        
        # Simple heuristics
        complexity = 0.2
        
        # Length factor
        if len(text) > 1000:
            complexity += 0.2
        if len(text) > 3000:
            complexity += 0.2
        
        # Keywords suggesting complexity
        complex_keywords = ["analyze", "compare", "synthesize", "evaluate", "design", "complex"]
        for kw in complex_keywords:
            if kw in text.lower():
                complexity += 0.1
        
        # Code-related tasks
        if "```" in text or "code" in text.lower():
            complexity += 0.2
        
        return min(complexity, 1.0)
    
    def select_model(self, messages) -> str:
        """Select appropriate model based on complexity"""
        complexity = self.estimate_complexity(messages)
        
        for tier, config in sorted(self.models.items(), key=lambda x: x[1]["max_complexity"]):
            if complexity <= config["max_complexity"]:
                print(f"📊 Complexity: {complexity:.2f} -> Using {config['name']}")
                return config["name"]
        
        return self.models["advanced"]["name"]
    
    def route(self, messages, **kwargs):
        """Route request to appropriate model"""
        model = self.select_model(messages)
        return self.client.chat.completions.create(
            model=model,
            messages=messages,
            **kwargs
        )

router = ModelRouter(client)

# Test routing
simple_request = [{"role": "user", "content": "What is 2+2?"}]
complex_request = [{"role": "user", "content": """
Analyze the following business scenario and provide a comprehensive recommendation:
Our company is considering migrating from an on-premises data warehouse to a cloud-based 
lakehouse architecture. We have 50TB of data, 200 concurrent users, and need to support 
both batch and real-time analytics. Compare the options, evaluate costs, and recommend 
an implementation strategy.
"""}]

print("Simple request:")
router.route(simple_request, max_tokens=50)

print("\nComplex request:")
router.route(complex_request, max_tokens=50)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary: Enterprise AI Service Class

# COMMAND ----------

class EnterpriseAIService:
    """Enterprise-grade Azure OpenAI service"""
    
    def __init__(self, endpoint, api_key):
        self.client = AzureOpenAI(
            azure_endpoint=endpoint,
            api_key=api_key,
            api_version="2024-02-15-preview"
        )
        self.cache = ResponseCache()
        self.rate_limiter = RateLimiter()
        self.metrics = MetricsCollector()
        self.moderator = ContentModerator(self.client)
        self.router = ModelRouter(self.client)
        self.prompts = PromptManager()
    
    def chat(self, messages, use_cache=True, moderate=True, auto_route=True, **kwargs):
        """Complete chat with all enterprise features"""
        
        # Content moderation
        if moderate:
            user_content = " ".join(m.get("content", "") for m in messages if m.get("role") == "user")
            is_safe, reason = self.moderator.check_input(user_content)
            if not is_safe:
                raise ValueError(f"Content moderation failed: {reason}")
        
        # Check cache
        if use_cache:
            cached = self.cache.get(messages, kwargs.get("model", "gpt-4o"), extra_params=kwargs if kwargs else None)
            if cached:
                return cached
        
        # Rate limiting
        self.rate_limiter.wait_if_needed()
        
        # Route to appropriate model
        if auto_route and "model" not in kwargs:
            model = self.router.select_model(messages)
            kwargs["model"] = model
        
        # Make request with retry
        start_time = time.time()
        response = robust_chat_completion(messages, **kwargs)
        
        # Cache response
        if use_cache:
            self.cache.set(messages, kwargs.get("model", "gpt-4o"), response, extra_params=kwargs if kwargs else None)
        
        # Sanitize output
        if moderate and response.choices[0].message.content:
            response.choices[0].message.content = self.moderator.sanitize_output(
                response.choices[0].message.content
            )
        
        # Record metrics
        self.metrics.record(APICallMetrics(
            timestamp=datetime.now().isoformat(),
            model=kwargs.get("model", "gpt-4"),
            prompt_tokens=response.usage.prompt_tokens if response.usage else 0,
            completion_tokens=response.usage.completion_tokens if response.usage else 0,
            total_tokens=response.usage.total_tokens if response.usage else 0,
            latency_ms=int((time.time() - start_time) * 1000),
            cached=False,
            success=True
        ))
        
        return response
    
    def get_metrics(self):
        """Get service metrics"""
        return self.metrics.get_summary()

# Initialize enterprise service
ai_service = EnterpriseAIService(endpoint, api_key)

# Test the service
response = ai_service.chat(
    messages=[{"role": "user", "content": "Explain the benefits of Delta Lake in one paragraph."}],
    max_tokens=200
)

print("Response:", response.choices[0].message.content)
print("\nService Metrics:", ai_service.get_metrics())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Retry with exponential backoff  
# MAGIC ✅ Rate limiting (requests and tokens)  
# MAGIC ✅ Response caching  
# MAGIC ✅ Input/output validation with Pydantic  
# MAGIC ✅ Prompt template management  
# MAGIC ✅ Metrics and monitoring  
# MAGIC ✅ Content safety and moderation  
# MAGIC ✅ Model routing for cost optimization  
# MAGIC ✅ Enterprise AI service class
