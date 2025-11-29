"""
Unit tests for cache decorator.
"""

import pytest
import asyncio
import time
from prefect_vrapper import cache, CacheConfig, get_cache_stats
from prefect_vrapper.cache.config import set_global_config, get_global_config
from prefect_vrapper.cache.storage import clear_cache
from prefect_vrapper.cache.exceptions import CacheKeyError


def setup_function():
    """Clear cache before each test."""
    clear_cache()


def test_cache_config_creation():
    """Test CacheConfig creation."""
    config = CacheConfig(
        ttl=300,
        enabled=True
    )
    assert config.ttl == 300
    assert config.enabled is True
    assert config.key_func is None


def test_cache_config_from_env(monkeypatch):
    """Test CacheConfig.from_env()."""
    monkeypatch.setenv("CACHE_TTL", "600")
    monkeypatch.setenv("CACHE_ENABLED", "false")
    
    config = CacheConfig.from_env()
    assert config.ttl == 600
    assert config.enabled is False


def test_global_cache_config():
    """Test global cache configuration."""
    custom_config = CacheConfig(ttl=120, enabled=True)
    
    set_global_config(custom_config)
    retrieved_config = get_global_config()
    
    assert retrieved_config.ttl == 120
    assert retrieved_config.enabled is True


def test_basic_cache_hit():
    """Test basic caching with cache hit."""
    call_count = 0
    
    @cache()
    def expensive_function(x):
        nonlocal call_count
        call_count += 1
        return x * 2
    
    # First call - cache miss
    result1 = expensive_function(5)
    assert result1 == 10
    assert call_count == 1
    
    # Second call with same args - cache hit
    result2 = expensive_function(5)
    assert result2 == 10
    assert call_count == 1  # Function not called again
    
    # Different args - cache miss
    result3 = expensive_function(10)
    assert result3 == 20
    assert call_count == 2


def test_cache_with_different_args():
    """Test cache differentiates between different arguments."""
    
    @cache()
    def add(a, b):
        return a + b
    
    assert add(1, 2) == 3
    assert add(2, 3) == 5
    assert add(1, 2) == 3  # Cache hit
    
    stats = get_cache_stats()
    assert stats['summary']['total_hits'] == 1
    assert stats['summary']['total_misses'] == 2


def test_cache_with_kwargs():
    """Test cache works with keyword arguments."""
    
    @cache()
    def greet(name, greeting="Hello"):
        return f"{greeting}, {name}!"
    
    result1 = greet("Alice")
    result2 = greet("Alice")  # Same, cache hit
    result3 = greet("Alice", greeting="Hi")  # Different kwargs
    result4 = greet(name="Alice")  # Different arg style but same values
    
    assert result1 == "Hello, Alice!"
    assert result2 == "Hello, Alice!"
    assert result3 == "Hi, Alice!"
    assert result4 == "Hello, Alice!"  # Should be cache hit


def test_cache_disabled():
    """Test caching can be disabled."""
    call_count = 0
    
    @cache(enabled=False)
    def no_cache_function(x):
        nonlocal call_count
        call_count += 1
        return x * 2
    
    result1 = no_cache_function(5)
    result2 = no_cache_function(5)
    
    assert call_count == 2  # Called both times


def test_cache_ttl():
    """Test cache TTL expiration."""
    call_count = 0
    
    @cache(ttl=1)  # 1 second TTL
    def ttl_function(x):
        nonlocal call_count
        call_count += 1
        return x * 2
    
    # First call
    result1 = ttl_function(5)
    assert call_count == 1
    
    # Immediate second call - cache hit
    result2 = ttl_function(5)
    assert call_count == 1
    
    # Wait for TTL to expire
    time.sleep(1.1)
    
    # Third call after expiration - cache miss
    result3 = ttl_function(5)
    assert call_count == 2


def test_custom_key_func():
    """Test custom cache key function."""
    
    @cache(key_func=lambda user_id, **kw: f"user_{user_id}")
    def get_user(user_id, include_history=False):
        return {"id": user_id, "history": include_history}
    
    result1 = get_user(123, include_history=True)
    result2 = get_user(123, include_history=False)  # Should be cache hit (key ignores include_history)
    
    assert result1 == result2  # Same cached result
    assert result1['history'] is True  # First result cached
    
    stats = get_cache_stats()
    assert stats['summary']['total_hits'] == 1
    assert stats['summary']['total_misses'] == 1


def test_cache_stats():
    """Test cache statistics tracking."""
    
    @cache()
    def func1(x):
        return x * 2
    
    @cache()
    def func2(x):
        return x + 1
    
    # Generate some hits and misses
    func1(1)  # miss
    func1(1)  # hit
    func1(1)  # hit
    func1(2)  # miss
    
    func2(1)  # miss
    func2(2)  # miss
    func2(1)  # hit
    
    stats = get_cache_stats()
    
    assert stats['functions']['func1']['hits'] == 2
    assert stats['functions']['func1']['misses'] == 2
    assert stats['functions']['func2']['hits'] == 1
    assert stats['functions']['func2']['misses'] == 2
    
    assert stats['summary']['total_hits'] == 3
    assert stats['summary']['total_misses'] == 4
    assert stats['summary']['hit_rate'] == "42.9%"


@pytest.mark.asyncio
async def test_async_cache():
    """Test caching with async functions."""
    call_count = 0
    
    @cache()
    async def async_expensive(x):
        nonlocal call_count
        call_count += 1
        await asyncio.sleep(0.01)
        return x * 2
    
    # First call - cache miss
    result1 = await async_expensive(5)
    assert result1 == 10
    assert call_count == 1
    
    # Second call - cache hit
    result2 = await async_expensive(5)
    assert result2 == 10
    assert call_count == 1


@pytest.mark.asyncio
async def test_async_cache_stats():
    """Test cache statistics with async functions."""
    
    @cache()
    async def async_func(x):
        await asyncio.sleep(0.01)
        return x + 1
    
    await async_func(1)  # miss
    await async_func(1)  # hit
    await async_func(2)  # miss
    
    stats = get_cache_stats()
    assert stats['functions']['async_func']['hits'] == 1
    assert stats['functions']['async_func']['misses'] == 2


def test_cache_preserves_function_attributes():
    """Test that decorator preserves function attributes."""
    
    @cache()
    def documented_function(x):
        """This function has documentation."""
        return x * 2
    
    assert documented_function.__name__ == "documented_function"
    assert documented_function.__doc__ == "This function has documentation."


def test_cache_with_complex_args():
    """Test caching with complex argument types."""
    
    @cache()
    def process_data(data_list, options):
        return len(data_list) + options.get('offset', 0)
    
    result1 = process_data([1, 2, 3], {'offset': 10})
    result2 = process_data([1, 2, 3], {'offset': 10})  # Cache hit
    result3 = process_data([1, 2, 3], {'offset': 20})  # Different options
    
    assert result1 == 13
    assert result2 == 13
    assert result3 == 23
    
    stats = get_cache_stats()
    assert stats['summary']['total_hits'] == 1
    assert stats['summary']['total_misses'] == 2


def test_cache_clear():
    """Test cache clearing."""
    
    @cache()
    def cached_func(x):
        return x * 2
    
    cached_func(1)
    cached_func(1)  # Hit
    
    stats_before = get_cache_stats()
    assert stats_before['summary']['total_hits'] == 1
    
    # Clear cache
    clear_cache()
    
    stats_after = get_cache_stats()
    assert stats_after == {}  # No stats after clear
    
    # Next call should be a miss
    cached_func(1)
    stats_new = get_cache_stats()
    assert stats_new['summary']['total_misses'] == 1
    assert stats_new['summary']['total_hits'] == 0


def test_cache_with_config():
    """Test cache with CacheConfig."""
    call_count = 0
    
    config = CacheConfig(ttl=60, enabled=True)
    
    @cache(config=config)
    def config_func(x):
        nonlocal call_count
        call_count += 1
        return x * 2
    
    result1 = config_func(5)
    result2 = config_func(5)
    
    assert result1 == 10
    assert call_count == 1  # Only called once due to cache
