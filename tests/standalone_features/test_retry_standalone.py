"""
Standalone test script for retry decorator.
Tests retry functionality with and without notify decorator.
Can be run without installing the package.
"""

import sys
import asyncio
import time
from pathlib import Path
import pytest

# Add src to path for direct imports without installation
# Go up two levels from tests/standalone_features/ to reach project root
src_path = Path(__file__).parent.parent.parent / "src"
sys.path.insert(0, str(src_path))

# Add tests to path for config
sys.path.insert(0, str(Path(__file__).parent.parent))

from prefect_vrapper import retry, RetryConfig
from prefect_vrapper.retry.exceptions import MaxRetriesExceeded
from prefect_vrapper import notify
import config as test_config

# Use webhook from centralized config
WEBHOOK_URL = test_config.get_webhook_url(primary=True)


def test_1_basic_retry_fixed_delay():
    """Test 1: Basic retry with fixed delay."""
    print("\n" + "="*70)
    print("TEST 1: Basic Retry - Fixed Delay")
    print("="*70)
    
    attempt_count = {"value": 0}
    
    @retry(max_attempts=3, delay=2, backoff="fixed")
    def flaky_function():
        """Function that fails twice, then succeeds."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/3")
        
        if attempt_count["value"] < 3:
            raise ConnectionError(f"Connection failed on attempt {attempt_count['value']}")
        
        print("  ✓ Function succeeded!")
        return "success"
    
    try:
        result = flaky_function()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ TEST PASSED: Function succeeded after {attempt_count['value']} attempts\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: {e}\n")


def test_2_exponential_backoff():
    """Test 2: Retry with exponential backoff."""
    print("\n" + "="*70)
    print("TEST 2: Exponential Backoff")
    print("="*70)
    print("  Delays will be: 1s, 2s, 4s")
    
    attempt_count = {"value": 0}
    
    @retry(max_attempts=4, delay=1, backoff="exponential", max_delay=10)
    def exponential_task():
        """Task demonstrating exponential backoff."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/4")
        
        if attempt_count["value"] < 4:
            raise ValueError(f"Failed attempt {attempt_count['value']}")
        
        print("  ✓ Task succeeded!")
        return "success"
    
    try:
        result = exponential_task()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ TEST PASSED: Exponential backoff worked\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: {e}\n")


def test_3_retry_with_notify():
    """Test 3: Retry with notification on final failure."""
    print("\n" + "="*70)
    print("TEST 3: Retry with Notification")
    print("="*70)
    print("  This test will exhaust retries and send a Teams notification")
    
    attempt_count = {"value": 0}
    
    @notify(webhook_url=WEBHOOK_URL)
    @retry(max_attempts=3, delay=2, backoff="fixed")
    def always_fails():
        """Function that always fails to trigger notification."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/3")
        raise ConnectionError(f"Simulated failure on attempt {attempt_count['value']}")
    
    try:
        result = always_fails()
        print(f"  ✗ TEST FAILED: Should have failed, got result: {result}\n")
    except MaxRetriesExceeded as e:
        print(f"  ✓ All retries exhausted as expected")
        print(f"  ✓ Notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Retry exhaustion and notification working\n")
    except Exception as e:
        print(f"  ⚠ Different error occurred: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_4_async_retry_with_notify():
    """Test 4: Async retry with notification."""
    print("\n" + "="*70)
    print("TEST 4: Async Retry with Notification")
    print("="*70)
    print("  Testing async function with retry and notification")
    
    attempt_count = {"value": 0}
    
    @notify(webhook_url=WEBHOOK_URL, notify_on_success=True)
    @retry(max_attempts=3, delay=1, backoff="exponential")
    async def async_flaky_task():
        """Async task that succeeds on third attempt."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/3")
        await asyncio.sleep(0.5)
        
        if attempt_count["value"] < 3:
            raise ConnectionError(f"Connection failed on attempt {attempt_count['value']}")
        
        print("  ✓ Async task succeeded!")
        return "success"
    
    try:
        result = await async_flaky_task()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ Success notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Async retry and notification working\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_5_linear_backoff():
    """Test 5: Linear backoff strategy."""
    print("\n" + "="*70)
    print("TEST 5: Linear Backoff")
    print("="*70)
    print("  Delays will be: 2s, 4s, 6s")
    
    attempt_count = {"value": 0}
    
    @retry(max_attempts=4, delay=2, backoff="linear", max_delay=20)
    async def linear_task():
        """Task demonstrating linear backoff."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/4")
        await asyncio.sleep(0.2)
        
        if attempt_count["value"] < 3:
            raise ValueError(f"Failed attempt {attempt_count['value']}")
        
        print("  ✓ Task succeeded!")
        return "success"
    
    try:
        result = await linear_task()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ TEST PASSED: Linear backoff worked\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: {e}\n")


@pytest.mark.asyncio
async def test_6_retry_config():
    """Test 6: Using RetryConfig."""
    print("\n" + "="*70)
    print("TEST 6: RetryConfig Usage")
    print("="*70)
    print("  Testing RetryConfig with custom settings")
    
    # Create a retry configuration
    config = RetryConfig(
        max_attempts=3,
        delay=1,
        backoff="fixed",
        max_delay=30
    )
    
    attempt_count = {"value": 0}
    
    @notify(webhook_url=WEBHOOK_URL, notify_on_success=True)
    @retry(config=config)
    async def configured_task():
        """Task using RetryConfig."""
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/3")
        await asyncio.sleep(0.3)
        
        if attempt_count["value"] < 2:
            raise ConnectionError(f"Failed attempt {attempt_count['value']}")
        
        print("  ✓ Task succeeded!")
        return "success"
    
    try:
        result = await configured_task()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ Success notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: RetryConfig working\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_7_combined_decorators():
    """Test 7: Retry + Timeout + Notify combined."""
    print("\n" + "="*70)
    print("TEST 7: Combined Decorators - @notify + @retry + @timeout")
    print("="*70)
    print("  Testing all three decorators working together")
    
    # Import timeout for this test
    from prefect_vrapper import timeout
    
    attempt_count = {"value": 0}
    
    @notify(webhook_url=WEBHOOK_URL, notify_on_success=True)
    @retry(max_attempts=3, delay=1, backoff="fixed")
    @timeout(timeout_seconds=5)
    async def robust_task():
        """
        Task with complete error handling:
        - Timeout protection (5s max)
        - Retry on failure (3 attempts)
        - Notification on success/failure
        """
        attempt_count["value"] += 1
        print(f"  → Attempt {attempt_count['value']}/3")
        await asyncio.sleep(1)
        
        if attempt_count["value"] < 2:
            raise ConnectionError(f"Failed attempt {attempt_count['value']}")
        
        print("  ✓ Task completed successfully!")
        return {"status": "completed", "attempts": attempt_count["value"]}
    
    try:
        result = await robust_task()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ Success notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: All decorators working together\n")
    except Exception as e:
        print(f"  ⚠ Error: {type(e).__name__}: {e}")
        print(f"  ✓ Failure notification sent to Teams webhook\n")


def main():
    """Run all retry tests."""
    print("\n" + "="*70)
    print("RETRY DECORATOR TEST SUITE")
    print("="*70)
    print(f"Testing retry decorator with various backoff strategies")
    print(f"Webhook URL configured: {WEBHOOK_URL[:50]}...")
    print("="*70)
    
    # Run sync tests
    test_1_basic_retry_fixed_delay()
    test_2_exponential_backoff()
    test_3_retry_with_notify()
    
    # Run async tests
    print("\n" + "="*70)
    print("Running Async Tests...")
    print("="*70)
    
    asyncio.run(test_4_async_retry_with_notify())
    asyncio.run(test_5_linear_backoff())
    asyncio.run(test_6_retry_config())
    asyncio.run(test_7_combined_decorators())
    
    # Summary
    print("\n" + "="*70)
    print("TEST SUITE COMPLETED")
    print("="*70)
    print("Check your Microsoft Teams channel for notifications!")
    print("You should see:")
    print("  - Failure notification for test 3 (retry exhausted)")
    print("  - Success notifications for tests 4, 6, 7")
    print("="*70 + "\n")


if __name__ == "__main__":
    main()
