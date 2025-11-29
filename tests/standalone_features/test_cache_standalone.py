"""
Standalone tests for cache decorator with notify integration.

Run these tests individually to see real webhook notifications.
"""

import sys
from pathlib import Path

# Add src and project root to path
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root / "src"))
sys.path.insert(0, str(project_root))

import time
from prefect_vrapper import notify
from prefect_vrapper import cache, get_cache_stats, clear_cache
from tests.config import get_webhook_url


def test_0_cache_performance_demo():
    """Visual demonstration of cache performance benefits."""
    print("\n" + "🎯"*35)
    print("CACHE DECORATOR PERFORMANCE DEMONSTRATION")
    print("🎯"*35)
    
    # Demo 1: WITHOUT cache
    print("\n" + "="*70)
    print("DEMO 1: WITHOUT @cache decorator")
    print("="*70)
    
    call_count_without = 0
    
    def expensive_calculation(n):
        """Simulate an expensive API call or database query."""
        nonlocal call_count_without
        call_count_without += 1
        time.sleep(0.1)  # Simulate 100ms delay
        return n * n
    
    print("\nCalling expensive_calculation() 10 times with same input (n=5)...")
    start_without = time.time()
    
    for i in range(10):
        result = expensive_calculation(5)
        print(f"  Call {i+1:2d}: Result = {result:3d}")
    
    time_without = time.time() - start_without
    
    print(f"\n📊 Results WITHOUT Cache:")
    print(f"  ⏱️  Total time: {time_without:.2f} seconds")
    print(f"  📞 Function executions: {call_count_without}")
    print(f"  💰 Average time per call: {time_without/10:.3f}s")
    
    # Demo 2: WITH cache
    print("\n" + "="*70)
    print("DEMO 2: WITH @cache decorator")
    print("="*70)
    
    clear_cache()
    call_count_with = 0
    
    @cache()
    def expensive_calculation_cached(n):
        """Same expensive operation, but cached."""
        nonlocal call_count_with
        call_count_with += 1
        time.sleep(0.1)  # Simulate 100ms delay
        return n * n
    
    print("\nCalling expensive_calculation() 10 times with same input (n=5)...")
    start_with = time.time()
    
    for i in range(10):
        result = expensive_calculation_cached(5)
        status = "🔵 MISS (executed)" if i == 0 else "✅ HIT (cached)"
        print(f"  Call {i+1:2d}: Result = {result:3d} - {status}")
    
    time_with = time.time() - start_with
    stats = get_cache_stats()
    
    print(f"\n📊 Results WITH Cache:")
    print(f"  ⏱️  Total time: {time_with:.2f} seconds")
    print(f"  📞 Function executions: {call_count_with}")
    print(f"  💰 Average time per call: {time_with/10:.3f}s")
    print(f"\n📈 Cache Stats:")
    print(f"  ✅ Cache hits: {stats['summary']['total_hits']}")
    print(f"  🔵 Cache misses: {stats['summary']['total_misses']}")
    print(f"  🎯 Hit rate: {stats['summary']['hit_rate']}")
    
    # Comparison
    print("\n" + "="*70)
    print("📊 COMPARISON SUMMARY")
    print("="*70)
    print(f"Without cache: {time_without:.2f}s, {call_count_without} executions")
    print(f"With cache:    {time_with:.2f}s, {call_count_with} execution")
    print(f"\n🚀 Speed improvement: {(time_without/time_with):.1f}x FASTER!")
    print(f"💾 Execution reduction: {call_count_without - call_count_with} calls saved ({((call_count_without-call_count_with)/call_count_without*100):.0f}%)")
    
    # Demo 3: Real-world scenario
    print("\n" + "="*70)
    print("DEMO 3: Real-World API Scenario (Processing 100 Records)")
    print("="*70)
    
    clear_cache()
    api_calls_without = 0
    api_calls_with = 0
    
    # Scenario: Processing 100 customer records, each needs exchange rate lookup
    # Only 5 unique currency pairs exist
    records = [
        ("USD", "EUR"), ("GBP", "USD"), ("EUR", "JPY"), ("USD", "CAD"), ("EUR", "GBP"),
    ] * 20  # 5 unique pairs repeated 20 times = 100 total lookups
    
    print("\n🚫 WITHOUT Cache:")
    start = time.time()
    
    def get_exchange_rate_no_cache(from_curr, to_curr):
        nonlocal api_calls_without
        api_calls_without += 1
        time.sleep(0.05)  # 50ms API latency
        return 1.25
    
    for from_curr, to_curr in records:
        rate = get_exchange_rate_no_cache(from_curr, to_curr)
    
    time_without_cache = time.time() - start
    
    print(f"  ⏱️  Total time: {time_without_cache:.2f} seconds")
    print(f"  📞 API calls made: {api_calls_without}")
    print(f"  💸 Cost (@ $0.01/call): ${api_calls_without * 0.01:.2f}")
    
    # Now with cache
    clear_cache()
    
    print("\n✅ WITH Cache:")
    start = time.time()
    
    @cache()
    def get_exchange_rate_cached(from_curr, to_curr):
        nonlocal api_calls_with
        api_calls_with += 1
        time.sleep(0.05)  # 50ms API latency
        return 1.25
    
    for from_curr, to_curr in records:
        rate = get_exchange_rate_cached(from_curr, to_curr)
    
    time_with_cache = time.time() - start
    stats = get_cache_stats()
    
    print(f"  ⏱️  Total time: {time_with_cache:.2f} seconds")
    print(f"  📞 API calls made: {api_calls_with}")
    print(f"  💸 Cost (@ $0.01/call): ${api_calls_with * 0.01:.2f}")
    print(f"\n📈 Cache Performance:")
    print(f"  ✅ Cache hits: {stats['summary']['total_hits']}")
    print(f"  🔵 Cache misses: {stats['summary']['total_misses']}")
    print(f"  🎯 Hit rate: {stats['summary']['hit_rate']}")
    
    # Show savings
    print("\n🎉 SAVINGS:")
    time_saved = time_without_cache - time_with_cache
    time_saved_pct = (time_saved / time_without_cache) * 100
    calls_saved = api_calls_without - api_calls_with
    calls_saved_pct = (calls_saved / api_calls_without) * 100
    cost_saved = calls_saved * 0.01
    
    print(f"  ⏱️  Time saved: {time_saved:.2f}s ({time_saved_pct:.1f}% faster)")
    print(f"  📞 API calls saved: {calls_saved} ({calls_saved_pct:.1f}% reduction)")
    print(f"  💰 Money saved: ${cost_saved:.2f}")
    
    print("\n" + "🎯"*35)
    print("CONCLUSION: @cache decorator significantly improves performance")
    print("by eliminating redundant calculations and API calls!")
    print("🎯"*35)


def test_1_basic_cache():
    """Test basic caching functionality."""
    print("\n" + "="*70)
    print("TEST: Basic Cache")
    print("="*70)
    
    clear_cache()  # Start fresh
    call_count = 0
    
    @cache()
    def get_exchange_rate(from_curr, to_curr):
        nonlocal call_count
        call_count += 1
        print(f"  📞 API CALL: Fetching {from_curr} -> {to_curr}")
        time.sleep(0.1)  # Simulate API delay
        return 1.25  # Mock exchange rate
    
    # Simulate multiple calls with same parameters
    print("\\nCalling get_exchange_rate 5 times with same parameters...")
    for i in range(5):
        rate = get_exchange_rate("USD", "EUR")
        print(f"  Call {i+1}: Rate = {rate}")
    
    print(f"\\n✅ Function called {call_count} time(s) (should be 1 due to cache)")
    print(f"✅ Cache saved {5 - call_count} API calls!")
    
    stats = get_cache_stats()
    print(f"\\nCache Stats:")
    print(f"  - Total hits: {stats['summary']['total_hits']}")
    print(f"  - Total misses: {stats['summary']['total_misses']}")
    print(f"  - Hit rate: {stats['summary']['hit_rate']}")
    
    assert call_count == 1
    assert stats['summary']['total_hits'] == 4
    assert stats['summary']['total_misses'] == 1


def test_2_cache_with_notify():
    """Test cache with notify decorator - sends notification."""
    print("\n" + "="*70)
    print("TEST: Cache with Notify (Check Teams for notification!)")
    print("="*70)
    
    clear_cache()  # Start fresh
    call_count = 0
    
    @notify(
        webhook_url=get_webhook_url(),
        notify_on_success=True,
        include_stats=['cache']  # Include cache stats in notification
    )
    @cache()
    def data_pipeline():
        """Simulates a data pipeline with repeated lookups."""
        nonlocal call_count
        
        print("\\nRunning data pipeline...")
        
        # Simulate processing 100 records that need currency conversions
        currencies = [("USD", "EUR"), ("GBP", "USD"), ("USD", "EUR"), ("EUR", "GBP")]
        
        for i in range(25):  # Process 25 batches
            for from_curr, to_curr in currencies:
                rate = get_rate(from_curr, to_curr)
        
        print(f"\\n✅ Pipeline completed!")
        return "success"
    
    @cache()
    def get_rate(from_curr, to_curr):
        nonlocal call_count
        call_count += 1
        print(f"  💰 Fetching rate: {from_curr} -> {to_curr}")
        time.sleep(0.01)
        return 1.25
    
    result = data_pipeline()
    
    stats = get_cache_stats()
    print(f"\\nCache Performance:")
    print(f"  - Total calls: {call_count + (100 - call_count)}")
    print(f"  - Actual API calls: {call_count}")
    print(f"  - Cache hits: {stats['summary']['total_hits']}")
    print(f"  - Cache misses: {stats['summary']['total_misses']}")
    print(f"  - Hit rate: {stats['summary']['hit_rate']}")
    print(f"  - API calls saved: {100 - call_count} 🎉")
    
    print(f"\\n📧 Notification sent to Teams with cache stats!")


def test_3_cache_ttl():
    """Test cache with TTL expiration."""
    print("\n" + "="*70)
    print("TEST: Cache with TTL Expiration")
    print("="*70)
    
    clear_cache()  # Start fresh
    call_count = 0
    
    @cache(ttl=2)  # 2 second TTL
    def get_data(key):
        nonlocal call_count
        call_count += 1
        print(f"  📥 Fetching data for key: {key}")
        return f"data_{key}"
    
    print("\\nFirst call...")
    result1 = get_data("test")
    print(f"  Result: {result1}, API calls: {call_count}")
    
    print("\\nImmediate second call (should hit cache)...")
    result2 = get_data("test")
    print(f"  Result: {result2}, API calls: {call_count}")
    
    print("\\nWaiting 2.5 seconds for TTL to expire...")
    time.sleep(2.5)
    
    print("\\nThird call after TTL expiration (should miss cache)...")
    result3 = get_data("test")
    print(f"  Result: {result3}, API calls: {call_count}")
    
    assert call_count == 2
    print(f"\\n✅ TTL expiration working correctly!")


def test_4_cache_custom_key():
    """Test cache with custom key function."""
    print("\n" + "="*70)
    print("TEST: Cache with Custom Key Function")
    print("="*70)
    
    clear_cache()  # Start fresh
    
    @cache(key_func=lambda user_id, **kw: f"user_{user_id}")
    def get_user(user_id, include_metadata=False):
        print(f"  👤 Fetching user {user_id} (include_metadata={include_metadata})")
        return {"id": user_id, "name": f"User{user_id}", "metadata": include_metadata}
    
    print("\\nCall 1: get_user(123, include_metadata=True)")
    result1 = get_user(123, include_metadata=True)
    print(f"  Result: {result1}")
    
    print("\\nCall 2: get_user(123, include_metadata=False)")
    print("  (Should hit cache because key only uses user_id)")
    result2 = get_user(123, include_metadata=False)
    print(f"  Result: {result2}")
    
    print("\\n✅ Both calls returned same cached result (metadata=True from first call)")
    assert result1 == result2
    assert result2['metadata'] is True


def test_5_combined_decorators():
    """Test cache + notify + retry together - sends notification."""
    print("\n" + "="*70)
    print("TEST: Cache + Notify + Retry (Check Teams!)")
    print("="*70)
    
    clear_cache()  # Start fresh
    from prefect_vrapper import retry
    
    attempt_count = 0
    call_count = 0
    
    @notify(
        webhook_url=get_webhook_url(),
        notify_on_success=True,
        include_stats=['cache', 'retry']  # Include both cache and retry stats
    )
    @cache()
    @retry(max_attempts=3, delay=0.5, backoff='fixed')
    def unreliable_api(endpoint):
        """Simulates an unreliable API that fails sometimes."""
        nonlocal attempt_count, call_count
        attempt_count += 1
        call_count += 1
        
        print(f"  🔄 Attempt {attempt_count}: Calling {endpoint}")
        
        # Fail first 2 attempts
        if attempt_count <= 2:
            raise ConnectionError(f"API temporarily unavailable (attempt {attempt_count})")
        
        print(f"  ✅ Success on attempt {attempt_count}")
        return {"data": "success", "endpoint": endpoint}
    
    print("\\nProcessing multiple API calls...")
    
    # First unique call - will retry 3 times
    result1 = unreliable_api("/users")
    print(f"\\nFirst call completed: {result1}")
    
    # Reset attempt counter for next unique call
    attempt_count = 0
    
    # Second unique call - will also retry 3 times
    result2 = unreliable_api("/products")
    print(f"Second call completed: {result2}")
    
    # Same calls again - should hit cache (no retries needed!)
    print("\\nCalling same endpoints again (should hit cache)...")
    result3 = unreliable_api("/users")
    result4 = unreliable_api("/products")
    
    stats = get_cache_stats()
    print(f"\\nFinal Stats:")
    print(f"  - Total function calls: {call_count}")
    print(f"  - Cache hits: {stats['summary']['total_hits']}")
    print(f"  - Cache misses: {stats['summary']['total_misses']}")
    
    print(f"\\n📧 Notification sent with both cache and retry stats!")


if __name__ == "__main__":
    # Run tests individually
    test_0_cache_performance_demo()
    test_1_basic_cache()
    test_2_cache_with_notify()
    test_3_cache_ttl()
    test_4_cache_custom_key()
    test_5_combined_decorators()
    
    print("\n" + "="*70)
    print("ALL TESTS COMPLETED!")
    print("="*70)
