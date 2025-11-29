"""
Retry decorator for Prefect flows and tasks.

Provides a decorator to automatically retry failed executions with configurable
backoff strategies.

Author: vish
License: MIT
"""

from .decorator import retry, get_retry_metadata
from .config import RetryConfig, set_global_config, get_global_config

__version__ = "0.1.0"
__author__ = "vish"
__license__ = "MIT"
__all__ = ["retry", "RetryConfig", "get_retry_metadata", "set_global_config", "get_global_config"]
