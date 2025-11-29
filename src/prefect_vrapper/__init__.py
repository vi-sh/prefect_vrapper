"""
Prefect Vrapper - Enterprise-grade decorators for Prefect flows and Python functions.

Provides four powerful decorators:
- @notify: Webhook notifications for failures, timeouts, and success
- @retry: Automatic retries with exponential/linear/fixed backoff
- @timeout: Execution time limits with graceful cancellation
- @cache: Flow-scoped result caching with TTL and stats

Author: vish
License: MIT
"""

from prefect_vrapper.notify import notify, NotifyConfig, set_default_config as set_notify_config
from prefect_vrapper.retry import retry, RetryConfig, get_retry_metadata, set_global_config as set_retry_config
from prefect_vrapper.timeout import timeout, TimeoutConfig, set_global_config as set_timeout_config
from prefect_vrapper.cache import cache, CacheConfig, get_cache_stats, clear_cache, set_global_config as set_cache_config

__version__ = "0.1.0"
__author__ = "vish"
__license__ = "MIT"

__all__ = [
    # Decorators
    "notify",
    "retry", 
    "timeout",
    "cache",
    # Configs
    "NotifyConfig",
    "RetryConfig",
    "TimeoutConfig",
    "CacheConfig",
    # Config setters
    "set_notify_config",
    "set_retry_config",
    "set_timeout_config",
    "set_cache_config",
    # Utilities
    "get_retry_metadata",
    "get_cache_stats",
    "clear_cache",
]
