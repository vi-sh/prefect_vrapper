"""
Thread-local cache storage for flow-scoped caching.
"""

import threading
import time
from typing import Any, Dict, Optional, Tuple
from datetime import datetime


# Thread-local storage for cache data and statistics
_cache_context = threading.local()


def _get_cache_store() -> Dict[str, Tuple[Any, Optional[float]]]:
    """
    Get the cache store for the current thread/flow.
    
    Returns:
        Dictionary mapping cache keys to (value, expiry_timestamp) tuples
    """
    if not hasattr(_cache_context, 'store'):
        _cache_context.store = {}
    return _cache_context.store


def _get_stats_store() -> Dict[str, Dict[str, int]]:
    """
    Get the statistics store for the current thread/flow.
    
    Returns:
        Dictionary mapping function names to hit/miss counts
    """
    if not hasattr(_cache_context, 'stats'):
        _cache_context.stats = {}
    return _cache_context.stats


def cache_get(key: str) -> Tuple[bool, Any]:
    """
    Get a value from cache.
    
    Args:
        key: Cache key
        
    Returns:
        Tuple of (hit: bool, value: Any)
        - If cache hit and not expired: (True, cached_value)
        - If cache miss or expired: (False, None)
    """
    store = _get_cache_store()
    
    if key not in store:
        return False, None
    
    value, expiry = store[key]
    
    # Check if expired
    if expiry is not None and time.time() > expiry:
        # Remove expired entry
        del store[key]
        return False, None
    
    return True, value


def cache_set(key: str, value: Any, ttl: Optional[int] = None) -> None:
    """
    Set a value in cache.
    
    Args:
        key: Cache key
        value: Value to cache
        ttl: Time-to-live in seconds (None = no expiration)
    """
    store = _get_cache_store()
    
    expiry = None
    if ttl is not None:
        expiry = time.time() + ttl
    
    store[key] = (value, expiry)


def record_cache_hit(func_name: str) -> None:
    """
    Record a cache hit for statistics.
    
    Args:
        func_name: Name of the function
    """
    stats = _get_stats_store()
    
    if func_name not in stats:
        stats[func_name] = {"hits": 0, "misses": 0}
    
    stats[func_name]["hits"] += 1


def record_cache_miss(func_name: str) -> None:
    """
    Record a cache miss for statistics.
    
    Args:
        func_name: Name of the function
    """
    stats = _get_stats_store()
    
    if func_name not in stats:
        stats[func_name] = {"hits": 0, "misses": 0}
    
    stats[func_name]["misses"] += 1


def get_cache_stats() -> Dict[str, Any]:
    """
    Get cache statistics for the current flow run.
    
    Returns:
        Dictionary with cache statistics including:
        - functions: Per-function hit/miss stats
        - summary: Overall statistics
    """
    stats = _get_stats_store()
    
    if not stats:
        return {}
    
    # Calculate summary
    total_hits = sum(s["hits"] for s in stats.values())
    total_misses = sum(s["misses"] for s in stats.values())
    total_calls = total_hits + total_misses
    hit_rate = f"{(total_hits / total_calls * 100):.1f}%" if total_calls > 0 else "0%"
    
    return {
        "functions": dict(stats),  # Copy to avoid external modification
        "summary": {
            "total_hits": total_hits,
            "total_misses": total_misses,
            "hit_rate": hit_rate
        }
    }


def clear_cache() -> None:
    """
    Clear all cache data and statistics.
    
    This is automatically called when a flow run ends.
    """
    if hasattr(_cache_context, 'store'):
        _cache_context.store.clear()
    
    if hasattr(_cache_context, 'stats'):
        _cache_context.stats.clear()
