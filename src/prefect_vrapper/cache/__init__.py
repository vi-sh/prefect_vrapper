"""
Cache decorator for Prefect flows and tasks.

Provides a decorator to cache function results during flow execution,
reducing redundant API calls, database queries, and expensive computations.

Author: vish
License: MIT
"""

from .decorator import cache, get_cache_stats
from .config import CacheConfig, set_global_config, get_global_config
from .storage import clear_cache

__version__ = "0.1.0"
__author__ = "vish"
__license__ = "MIT"
__all__ = ["cache", "CacheConfig", "get_cache_stats", "clear_cache", "set_global_config", "get_global_config"]
