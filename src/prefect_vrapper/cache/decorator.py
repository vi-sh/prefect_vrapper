"""
Cache decorator implementation for Prefect flows and tasks.
"""

import asyncio
import functools
import hashlib
import inspect
import json
from typing import Any, Callable, Optional, TypeVar

from .config import CacheConfig, get_global_config
from .storage import (
    cache_get,
    cache_set,
    record_cache_hit,
    record_cache_miss,
    get_cache_stats,
    clear_cache
)
from .exceptions import CacheKeyError

# Type variable for decorated function
F = TypeVar('F', bound=Callable[..., Any])


def _generate_cache_key(
    func_name: str,
    args: tuple,
    kwargs: dict,
    key_func: Optional[Callable] = None
) -> str:
    """
    Generate a cache key from function name and arguments.
    
    Args:
        func_name: Name of the function
        args: Positional arguments
        kwargs: Keyword arguments
        key_func: Optional custom key generation function
        
    Returns:
        Cache key string
        
    Raises:
        CacheKeyError: If key generation fails
    """
    try:
        if key_func is not None:
            # Use custom key function
            custom_key = key_func(*args, **kwargs)
            return f"{func_name}:{custom_key}"
        
        # Default key generation: hash of arguments
        # Convert args and kwargs to a stable string representation
        args_str = json.dumps(args, sort_keys=True, default=str)
        kwargs_str = json.dumps(kwargs, sort_keys=True, default=str)
        combined = f"{args_str}|{kwargs_str}"
        
        # Hash to keep key size manageable
        args_hash = hashlib.md5(combined.encode()).hexdigest()
        
        return f"{func_name}:{args_hash}"
    
    except Exception as e:
        raise CacheKeyError(f"Failed to generate cache key: {e}")


def cache(
    ttl: Optional[int] = None,
    enabled: bool = True,
    key_func: Optional[Callable] = None,
    config: Optional[CacheConfig] = None
) -> Callable[[F], F]:
    """
    Decorator to cache function results during flow execution.
    
    The cache is flow-scoped (thread-local) and automatically cleaned up
    when the flow completes. Useful for avoiding redundant API calls,
    database queries, or expensive computations within a single flow run.
    
    Args:
        ttl: Time-to-live in seconds (None = cache for entire flow run)
        enabled: Whether caching is enabled (allows conditional caching)
        key_func: Optional function to generate custom cache keys
        config: CacheConfig instance (uses global config if not provided)
        
    Returns:
        Decorated function with caching
        
    Examples:
        Basic caching:
        ```python
        @cache()
        def get_exchange_rate(from_curr, to_curr):
            return api.fetch_rate(from_curr, to_curr)
        ```
        
        With TTL:
        ```python
        @cache(ttl=300)  # Cache for 5 minutes
        def get_user_data(user_id):
            return db.query(user_id)
        ```
        
        Custom key function:
        ```python
        @cache(key_func=lambda user_id, **kw: f"user_{user_id}")
        def get_user(user_id, include_history=False):
            # Cache ignores include_history parameter
            pass
        ```
        
        Conditional caching:
        ```python
        @cache(enabled=os.getenv("ENABLE_CACHE") == "true")
        def expensive_operation():
            pass
        ```
    """
    def decorator(func: F) -> F:
        # Determine configuration
        if config is not None:
            cfg = config
        else:
            global_cfg = get_global_config()
            cfg = global_cfg if global_cfg is not None else CacheConfig(
                ttl=ttl,
                enabled=enabled,
                key_func=key_func
            )
        
        # Use decorator parameters if config doesn't override
        final_ttl = ttl if ttl is not None else cfg.ttl
        final_enabled = enabled if config is None else cfg.enabled
        final_key_func = key_func if key_func is not None else cfg.key_func
        
        func_name = func.__name__
        
        # Check if function is async
        is_async = asyncio.iscoroutinefunction(func)
        
        if is_async:
            @functools.wraps(func)
            async def async_wrapper(*args, **kwargs):
                """Async wrapper with caching logic."""
                
                # If caching disabled, just call the function
                if not final_enabled:
                    return await func(*args, **kwargs)
                
                try:
                    # Generate cache key
                    cache_key = _generate_cache_key(func_name, args, kwargs, final_key_func)
                    
                    # Try to get from cache
                    hit, cached_value = cache_get(cache_key)
                    
                    if hit:
                        # Cache hit
                        record_cache_hit(func_name)
                        return cached_value
                    
                    # Cache miss - execute function
                    record_cache_miss(func_name)
                    result = await func(*args, **kwargs)
                    
                    # Store in cache
                    cache_set(cache_key, result, final_ttl)
                    
                    return result
                
                except CacheKeyError:
                    # If key generation fails, just execute without caching
                    return await func(*args, **kwargs)
            
            return async_wrapper
        
        else:
            @functools.wraps(func)
            def sync_wrapper(*args, **kwargs):
                """Sync wrapper with caching logic."""
                
                # If caching disabled, just call the function
                if not final_enabled:
                    return func(*args, **kwargs)
                
                try:
                    # Generate cache key
                    cache_key = _generate_cache_key(func_name, args, kwargs, final_key_func)
                    
                    # Try to get from cache
                    hit, cached_value = cache_get(cache_key)
                    
                    if hit:
                        # Cache hit
                        record_cache_hit(func_name)
                        return cached_value
                    
                    # Cache miss - execute function
                    record_cache_miss(func_name)
                    result = func(*args, **kwargs)
                    
                    # Store in cache
                    cache_set(cache_key, result, final_ttl)
                    
                    return result
                
                except CacheKeyError:
                    # If key generation fails, just execute without caching
                    return func(*args, **kwargs)
            
            return sync_wrapper
    
    return decorator
