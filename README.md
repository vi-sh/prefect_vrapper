# prefect-vrapper

A comprehensive collection of Prefect decorators that add enterprise-grade capabilities to your workflows: notifications, automatic retries, timeout enforcement, and intelligent caching.

[![Python 3.8+](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## 🎯 Overview

**prefect-vrapper** provides four powerful decorators that work standalone or compose beautifully together:

| Decorator | Purpose | Key Features |
|-----------|---------|-------------|
| **@notify** | Send alerts on success/failure | Teams/Slack webhooks, rich metadata, stats collection |
| **@retry** | Automatic retry with backoff | Exponential/linear/fixed backoff, attempt tracking |
| **@timeout** | Enforce execution time limits | Cross-platform, cleanup callbacks, async support |
| **@cache** | Flow-scoped result caching | TTL support, custom keys, performance stats |

## ✨ Key Features

- 🎯 **Simple Decorators**: Just add `@decorator` to your Prefect flows or any Python function
- 🚨 **Intelligent Notifications**: Get notified with rich context and performance stats
- 🔄 **Smart Retries**: Configurable backoff strategies with attempt tracking
- ⏱️ **Timeout Protection**: Prevent runaway processes with time limits
- 💾 **Performance Caching**: Reduce redundant API calls and computations
- 📊 **Stats Integration**: Track retry attempts, cache hits, and more in notifications
- 🔧 **Highly Composable**: Stack decorators for powerful workflow patterns
- 🪝 **Webhook Support**: Works with Microsoft Teams, Slack, and other services
- 🔄 **Universal**: Works with Prefect flows, regular functions, async functions, and class methods

## 📦 Installation

```bash
pip install prefect-vrapper
```

Or install from source:

```bash
git clone https://github.com/vi-sh/prefect-vrapper.git
cd prefect-vrapper
pip install -e .
```

**Note:** Prefect is optional. All decorators work with regular Python functions.

## 🚀 Quick Start

### 1. @notify - Send Alerts on Success/Failure

```python
from prefect import flow
from prefect_vrapper import notify

@flow
@notify(webhook_url="https://your-webhook-url", notify_on_success=True)
def my_flow():
    # Your flow logic here
    print("Processing data...")
    # Get notified on success or failure!
```

### 2. @retry - Automatic Retries with Backoff

```python
from prefect_vrapper import retry

@retry(max_attempts=3, backoff='exponential', delay=1.0)
def flaky_api_call():
    # Automatically retries up to 3 times with exponential backoff
    response = requests.get("https://api.example.com/data")
    return response.json()
```

### 3. @timeout - Enforce Time Limits

```python
from prefect_vrapper import timeout

@timeout(timeout_seconds=30)
def long_running_task():
    # Raises TimeoutError if execution exceeds 30 seconds
    process_large_dataset()
```

### 4. @cache - Flow-Scoped Result Caching

```python
from prefect_vrapper import cache

@cache(ttl=300)  # Cache for 5 minutes
def get_exchange_rate(from_currency, to_currency):
    # Expensive API call - results cached automatically
    return api.get_rate(from_currency, to_currency)
```

### 🎨 Combining Decorators (The Power Move!)

```python
from prefect import flow
from prefect_vrapper import notify, retry, timeout, cache

@flow
@notify(
    webhook_url="https://teams-webhook-url",
    notify_on_success=True,
    include_stats=['retry', 'cache']  # Include performance stats!
)
@retry(max_attempts=3, backoff='exponential')
@timeout(timeout_seconds=300)
@cache(ttl=600)
def production_pipeline():
    """
    This pipeline has it all:
    - Retries on failure (exponential backoff)
    - 5-minute timeout protection
    - 10-minute result caching
    - Teams notification with retry + cache stats
    """
    return process_critical_data()
```

## 📚 Detailed Feature Guide

### @notify - Intelligent Alerting

Send rich notifications to Teams, Slack, or any webhook service with automatic metadata.

**Basic Usage:**

```python
from prefect_vrapper import notify

@notify(webhook_url="https://your-webhook-url")
def data_pipeline():
    process_data()
```

**With Stats Collection:**

```python
@notify(
    webhook_url="https://webhook-url",
    notify_on_success=True,
    include_stats=['retry', 'cache']  # Collect decorator stats!
)
@retry(max_attempts=3)
@cache(ttl=300)
def monitored_pipeline():
    # Notification includes retry attempts and cache hit rate!
    return expensive_operation()
```

**Environment Variables:**

```bash
export WEBHOOK_URL="https://your-teams-webhook-url"
export PREFECT_FLOW_RUN_URL="https://your-prefect-server/flow-runs/"
export NOTIFY_TIMEOUT_THRESHOLD="300"
```

**Features:**
- Automatic failure alerts with exception details
- Success notifications (optional)
- Long-running flow alerts
- Custom metadata via kwargs
- Performance stats from other decorators
- Prefect context integration

---

### @retry - Smart Retry Logic

Automatically retry failed operations with configurable backoff strategies.

**Backoff Strategies:**

```python
from prefect_vrapper import retry

# Fixed delay between retries
@retry(max_attempts=3, backoff='fixed', delay=2.0)
def fixed_retry():
    pass

# Exponential backoff (1s, 2s, 4s, 8s...)
@retry(max_attempts=5, backoff='exponential', delay=1.0)
def exponential_retry():
    pass

# Linear backoff (1s, 2s, 3s, 4s...)
@retry(max_attempts=4, backoff='linear', delay=1.0)
def linear_retry():
    pass
```

**With Conditional Retry:**

```python
from prefect_vrapper import retry

@retry(
    max_attempts=3,
    backoff='exponential',
    retry_on=[ConnectionError, TimeoutError],  # Only retry these
    exclude=[ValueError]  # Never retry these
)
def selective_retry():
    api_call()
```

**Features:**
- Three backoff strategies (fixed, exponential, linear)
- Selective exception handling
- Async function support
- Attempt tracking and metadata
- Integrates with @notify for stats

---

### @timeout - Execution Time Limits

Prevent runaway processes by enforcing strict time limits.

**Basic Usage:**

```python
from prefect_vrapper import timeout

@timeout(timeout_seconds=30)
def must_complete_quickly():
    # Raises TimeoutError if not done in 30 seconds
    process_data()
```

**With Cleanup:**

```python
@timeout(timeout_seconds=60, cleanup_callback=lambda: cleanup_resources())
def with_cleanup():
    # Cleanup callback runs if timeout occurs
    long_running_task()
```

**Async Support:**

```python
@timeout(timeout_seconds=10)
async def async_operation():
    await fetch_data()
```

**Features:**
- Cross-platform (Windows threading, Unix signals)
- Cleanup callbacks
- Async function support
- Configurable via environment variables

**Note:** Timeout is a **safety mechanism**, not a performance tracker. It doesn't collect stats for `include_stats` because execution time is already tracked by Prefect and @notify.

---

### @cache - Flow-Scoped Caching

Dramatically reduce redundant API calls and expensive computations with intelligent caching.

**Basic Usage:**

```python
from prefect_vrapper import cache

@cache()
def get_user_data(user_id):
    # Cached for the entire flow run
    return expensive_api_call(user_id)
```

**With TTL (Time-To-Live):**

```python
@cache(ttl=300)  # Cache for 5 minutes
def get_exchange_rate(from_curr, to_curr):
    return api.get_rate(from_curr, to_curr)
```

**Custom Cache Keys:**

```python
@cache(key_func=lambda user_id, **kw: f"user_{user_id}")
def get_user(user_id, include_metadata=False):
    # Cache key only uses user_id, ignores other params
    return fetch_user(user_id)
```

**Performance Stats:**

```python
from prefect_vrapper import cache, get_cache_stats

@cache()
def cached_operation():
    return expensive_call()

# Later in your flow...
stats = get_cache_stats()
print(f"Cache hit rate: {stats['summary']['hit_rate']}")
# Output: Cache hit rate: 95.0%
```

**Real-World Example:**

```python
@cache(ttl=600)
def get_stock_price(symbol):
    # Expensive API call with rate limits
    return api.get_price(symbol)

# Process 1000 trades, but only 10 unique symbols
for trade in trades:  # 1000 trades
    price = get_stock_price(trade.symbol)  # Only 10 API calls!
    
# Result: 99% cache hit rate, 990 API calls saved!
```

**Features:**
- Flow-scoped (thread-local isolation)
- Optional TTL expiration
- Custom key generation
- Automatic stats tracking
- Async function support
- Integrates with @notify for performance metrics

---

## 🎯 Complete Example: Production ETL Pipeline

```python
from prefect import flow, task
from prefect_vrapper import notify, retry, timeout, cache
import os

# Configuration
WEBHOOK = os.getenv("WEBHOOK_URL")

@cache(ttl=300)
def get_api_data(endpoint):
    """Cached API calls - reduces load on external services."""
    return requests.get(f"https://api.example.com/{endpoint}").json()

@retry(max_attempts=3, backoff='exponential', delay=1.0)
@timeout(timeout_seconds=30)
@task
def extract_data(source):
    """Extract with retry and timeout protection."""
    return get_api_data(source)

@task
def transform_data(data):
    """Transform the data."""
    return [process_record(r) for r in data]

@retry(max_attempts=2, backoff='fixed', delay=5.0)
@timeout(timeout_seconds=60)
@task
def load_data(data):
    """Load with retry on database errors."""
    database.bulk_insert(data)

@flow
@notify(
    webhook_url=WEBHOOK,
    notify_on_success=True,
    include_stats=['retry', 'cache'],
    environment="production",
    pipeline="customer_etl"
)
@timeout(timeout_seconds=600)  # 10-minute overall limit
def customer_etl_pipeline():
    """
    Complete ETL pipeline with:
    - Automatic retries on failures
    - Timeout protection at task and flow level
    - Intelligent caching of API calls
    - Teams notification with performance stats
    """
    raw_data = extract_data("customers")
    cleaned_data = transform_data(raw_data)
    load_data(cleaned_data)
    
    return {"status": "success", "records": len(cleaned_data)}

if __name__ == "__main__":
    customer_etl_pipeline()
```

**Notification Output:**
```
✅ Flow Succeeded: customer_etl_pipeline
Duration: 45 seconds
Environment: production

📊 Performance Stats:
Retry Stats:
  - Total attempts: 5
  - Successful retries: 2
  - Backoff: exponential
  
Cache Stats:
  - Total hits: 847
  - Total misses: 12
  - Hit rate: 98.6%
  - API calls saved: 847
```

## ⚙️ Configuration

All decorators support both environment variables and programmatic configuration.

### Environment Variables

**@notify:**
```bash
WEBHOOK_URL="https://your-webhook-url"
PREFECT_FLOW_RUN_URL="https://your-prefect-server/flow-runs/"
NOTIFY_TIMEOUT_THRESHOLD="300"
NOTIFY_MAX_MESSAGE_CHARS="500"
```

**@retry:**
```bash
RETRY_MAX_ATTEMPTS="3"
RETRY_BACKOFF_STRATEGY="exponential"
RETRY_DELAY="1.0"
```

**@timeout:**
```bash
TIMEOUT_SECONDS="60"
```

**@cache:**
```bash
CACHE_TTL="300"
CACHE_ENABLED="true"
```

### Programmatic Configuration

```python
from prefect_vrapper import (
    NotifyConfig, RetryConfig, TimeoutConfig, CacheConfig,
    set_notify_config, set_retry_config, set_timeout_config, set_cache_config,
    notify, retry, timeout, cache
)

# Set global defaults
set_notify_config(NotifyConfig(
    webhook_url="https://webhook-url",
    timeout_threshold=300
))

set_retry_config(RetryConfig(
    max_attempts=3,
    backoff_strategy='exponential'
))

set_timeout_config(TimeoutConfig(
    timeout_seconds=60
))

set_cache_config(CacheConfig(
    ttl=300,
    enabled=True
))

# Now all decorators use these defaults
@notify()
@retry()
@timeout()
@cache()
def my_function():
    pass
```

## 📊 Performance Benefits

### Cache Decorator Savings

Real-world example from our test suite:

**Scenario:** Processing 100 customer records, each requiring a currency conversion lookup (5 unique currency pairs)

**Without @cache:**
- ⏱️ Time: 6.20 seconds
- 📞 API calls: 100
- 💸 Cost (@$0.01/call): $1.00

**With @cache:**
- ⏱️ Time: 0.31 seconds (95% faster!)
- 📞 API calls: 5
- 💸 Cost: $0.05
- 💰 **Savings: $0.95 and 5.9 seconds**

**Cache hit rate: 95%** 🎉

### Retry Decorator Benefits

- Handles transient failures automatically
- Exponential backoff prevents API hammering
- Tracks all attempts for debugging
- Works with @notify for failure analysis

### Combined Power

```python
@notify(webhook_url="...", include_stats=['retry', 'cache'])
@retry(max_attempts=3, backoff='exponential')
@cache(ttl=600)
def production_api_call(endpoint):
    return api.get(endpoint)

# Result notification shows:
# - Cache hit rate: 96.3%
# - Total retries: 2
# - API calls saved: 487
# - Total time: 0.5s (vs 45s without cache)
```

## 🔗 Webhook Setup

### Microsoft Teams

1. Go to your Teams channel
2. Click `...` menu → **Connectors** → **Incoming Webhook**
3. Configure and copy the webhook URL
4. Set as `WEBHOOK_URL` environment variable

### Slack

1. Create a Slack app at api.slack.com/apps
2. Enable Incoming Webhooks
3. Add webhook to your workspace
4. Copy webhook URL and set as `WEBHOOK_URL`

## 🧪 Testing

### Run All Tests

```bash
# Unit tests
pytest tests/test_notify.py tests/test_retry.py tests/test_timeout.py tests/test_cache.py -v

# Integration tests (sends real webhooks)
python tests/standalone_features/test_cache_standalone.py
python tests/standalone_features/test_notify_standalone.py
python tests/standalone_features/test_retry_standalone.py
python tests/standalone_features/test_timeout_standalone.py
```

### Test Coverage

- ✅ 57 comprehensive unit tests
- ✅ 22 integration tests
- ✅ All decorators tested individually and combined
- ✅ Async function support tested
- ✅ Stats integration tested

## 🐛 Troubleshooting

**Notifications not sending?**
1. Verify `WEBHOOK_URL` is set correctly
2. Check webhook URL is valid and accessible
3. Enable debug logging:
   ```python
   import logging
   logging.basicConfig(level=logging.DEBUG)
   ```

**Cache not working?**
- Cache is flow-scoped (thread-local)
- Each flow run gets isolated cache
- Use `clear_cache()` to manually reset

**Timeout not triggering?**
- On Windows, uses threading (may have slight delay)
- On Unix, uses signals (more precise)
- Async functions use `asyncio.wait_for()`

**Retry not retrying?**
- Check `retry_on` and `exclude` exception filters
- Verify exception type matches filter
- Check logs for retry attempt messages

## 🛠️ Development

### Setup Development Environment

```bash
git clone https://github.com/vi-sh/prefect-vrapper.git
cd prefect-vrapper
pip install -e ".[dev]"
```

### Project Structure

```
prefect-vrapper/
├── src/
│   ├── notify/       # Notification decorator
│   ├── retry/        # Retry decorator
│   ├── timeout/      # Timeout decorator
│   └── cache/        # Cache decorator
├── tests/
│   ├── test_*.py     # Unit tests
│   └── standalone_features/  # Integration tests
├── examples/         # Usage examples
└── docs/            # Documentation
```

### Run Tests

```bash
# All unit tests
pytest tests/ -v

# Specific feature
pytest tests/test_cache.py -v

# With coverage
pytest tests/ --cov=src --cov-report=html
```

## 📄 License

MIT License - see LICENSE file for details

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 💬 Support

- 📖 **Documentation:** See [`examples/`](examples/ ) directory for detailed guides
- 🐛 **Issues:** Report bugs on [GitHub Issues](https://github.com/vi-sh/prefect-vrapper/issues)
- 💡 **Discussions:** Ask questions in [GitHub Discussions](https://github.com/vi-sh/prefect-vrapper/discussions)

## 👤 Author

**vish**
- GitHub: [@vishwa](https://github.com/vi-sh)
- Project: [prefect-vrapper](https://github.com/vi-sh/prefect-vrapper)

## 📝 Changelog

See [CHANGELOG.md](CHANGELOG.md) for release history.

## 🌟 Why prefect-vrapper?

**"vrapper"** = **V**ersatile **R**eliability **A**nd **P**erformance **P**atterns for **E**nterprise **R**esilience

- ✅ Production-tested patterns
- ✅ Minimal dependencies
- ✅ Comprehensive test coverage
- ✅ Works with or without Prefect
- ✅ Active maintenance and support

---

**Built with ❤️ for reliable workflow orchestration**
