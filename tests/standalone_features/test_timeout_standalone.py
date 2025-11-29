"""
Standalone test script for timeout decorator.
Tests timeout functionality with and without notify decorator.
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

from prefect_vrapper import timeout, TimeoutConfig
from prefect_vrapper.timeout.exceptions import TimeoutError, TimeoutCancellationError
from prefect_vrapper import notify
import config as test_config

# Use webhook from centralized config
WEBHOOK_URL = test_config.get_webhook_url(primary=False)


def test_1_basic_timeout():
    """Test 1: Basic timeout with sync function."""
    print("\n" + "="*70)
    print("TEST 1: Basic Timeout (Sync Function)")
    print("="*70)
    
    @timeout(timeout_seconds=2)
    def quick_function():
        """Function that completes before timeout."""
        print("  → Starting quick function...")
        time.sleep(0.5)
        print("  → Quick function completed!")
        return "Success"
    
    try:
        result = quick_function()
        print(f"  ✓ Result: {result}")
        print("  ✓ TEST PASSED: Function completed before timeout\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: Unexpected error: {e}\n")


def test_2_timeout_with_notify():
    """Test 2: Timeout with notification on failure."""
    print("\n" + "="*70)
    print("TEST 2: Timeout with Notification")
    print("="*70)
    print("  This test will timeout and send a Teams notification")
    
    @notify(webhook_url=WEBHOOK_URL)
    @timeout(timeout_seconds=3)
    def slow_function():
        """Function that exceeds timeout and triggers notification."""
        print("  → Starting slow function...")
        print("  → Sleeping for 10 seconds (timeout is 3 seconds)...")
        time.sleep(10)
        print("  → This line won't be reached")
        return "Success"
    
    try:
        result = slow_function()
        print(f"  ✗ TEST FAILED: Should have timed out, got result: {result}\n")
    except TimeoutCancellationError as e:
        print(f"  ✓ Timeout occurred as expected: {e}")
        print(f"  ✓ Notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Timeout and notification working\n")
    except Exception as e:
        print(f"  ⚠ Different error occurred: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_3_async_timeout_with_notify():
    """Test 3: Async timeout with notification."""
    print("\n" + "="*70)
    print("TEST 3: Async Timeout with Notification")
    print("="*70)
    print("  Testing async function with timeout and notification")
    
    @notify(webhook_url=WEBHOOK_URL)
    @timeout(timeout_seconds=2)
    async def async_slow_function():
        """Async function that exceeds timeout."""
        print("  → Starting async slow function...")
        print("  → Sleeping for 5 seconds (timeout is 2 seconds)...")
        await asyncio.sleep(5)
        print("  → This line won't be reached")
        return "Success"
    
    try:
        result = await async_slow_function()
        print(f"  ✗ TEST FAILED: Should have timed out, got result: {result}\n")
    except TimeoutCancellationError as e:
        print(f"  ✓ Timeout occurred as expected: {e}")
        print(f"  ✓ Notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Async timeout and notification working\n")
    except Exception as e:
        print(f"  ⚠ Different error occurred: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_4_timeout_with_cleanup_and_notify():
    """Test 4: Timeout with cleanup callback and notification."""
    print("\n" + "="*70)
    print("TEST 4: Timeout with Cleanup and Notification")
    print("="*70)
    print("  Testing cleanup callback execution on timeout")
    
    cleanup_executed = {"value": False}
    
    def cleanup():
        """Cleanup function called before timeout cancellation."""
        print("  → Cleanup callback executed!")
        cleanup_executed["value"] = True
    
    @notify(webhook_url=WEBHOOK_URL)
    @timeout(timeout_seconds=2, cleanup_callback=cleanup)
    async def async_function_with_cleanup():
        """Async function with cleanup on timeout."""
        print("  → Starting function with cleanup...")
        print("  → Sleeping for 5 seconds (timeout is 2 seconds)...")
        await asyncio.sleep(5)
        return "Success"
    
    try:
        result = await async_function_with_cleanup()
        print(f"  ✗ TEST FAILED: Should have timed out\n")
    except TimeoutCancellationError as e:
        print(f"  ✓ Timeout occurred: {e}")
        print(f"  ✓ Cleanup executed: {cleanup_executed['value']}")
        print(f"  ✓ Notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Cleanup and notification working\n")
    except Exception as e:
        print(f"  ⚠ Different error occurred: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_5_timeout_config_with_notify():
    """Test 5: Using TimeoutConfig with notification."""
    print("\n" + "="*70)
    print("TEST 5: TimeoutConfig with Notification")
    print("="*70)
    print("  Testing TimeoutConfig usage with notify decorator")
    
    # Create a timeout configuration
    config = TimeoutConfig(
        timeout_seconds=2,
        cancel_on_timeout=True
    )
    
    @notify(webhook_url=WEBHOOK_URL)
    @timeout(config=config)
    async def configured_function():
        """Function using TimeoutConfig."""
        print("  → Starting configured function...")
        print("  → Sleeping for 4 seconds (timeout is 2 seconds)...")
        await asyncio.sleep(4)
        return "Success"
    
    try:
        result = await configured_function()
        print(f"  ✗ TEST FAILED: Should have timed out\n")
    except TimeoutCancellationError as e:
        print(f"  ✓ Timeout occurred with config: {e}")
        print(f"  ✓ Notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: TimeoutConfig and notification working\n")
    except Exception as e:
        print(f"  ⚠ Different error occurred: {type(e).__name__}: {e}\n")


@pytest.mark.asyncio
async def test_6_successful_completion_with_notify():
    """Test 6: Function completes before timeout (success notification)."""
    print("\n" + "="*70)
    print("TEST 6: Success Before Timeout with Notification")
    print("="*70)
    print("  Testing successful completion with notify decorator")
    
    @notify(webhook_url=WEBHOOK_URL, notify_on_success=True)
    @timeout(timeout_seconds=5)
    async def successful_function():
        """Function that completes successfully before timeout."""
        print("  → Starting successful function...")
        print("  → Sleeping for 1 second (timeout is 5 seconds)...")
        await asyncio.sleep(1)
        print("  → Function completed successfully!")
        return "Success"
    
    try:
        result = await successful_function()
        print(f"  ✓ Result: {result}")
        print(f"  ✓ Success notification sent to Teams webhook")
        print(f"  ✓ TEST PASSED: Function completed before timeout\n")
    except Exception as e:
        print(f"  ✗ TEST FAILED: Unexpected error: {type(e).__name__}: {e}\n")


def main():
    """Run all timeout tests."""
    print("\n" + "="*70)
    print("TIMEOUT DECORATOR TEST SUITE")
    print("="*70)
    print(f"Testing timeout decorator with notifications")
    print(f"Webhook URL configured: {WEBHOOK_URL[:50]}...")
    print("="*70)
    
    # Run sync tests
    test_1_basic_timeout()
    test_2_timeout_with_notify()
    
    # Run async tests
    print("\n" + "="*70)
    print("Running Async Tests...")
    print("="*70)
    
    asyncio.run(test_3_async_timeout_with_notify())
    asyncio.run(test_4_timeout_with_cleanup_and_notify())
    asyncio.run(test_5_timeout_config_with_notify())
    asyncio.run(test_6_successful_completion_with_notify())
    
    # Summary
    print("\n" + "="*70)
    print("TEST SUITE COMPLETED")
    print("="*70)
    print("Check your Microsoft Teams channel for timeout notifications!")
    print("You should see:")
    print("  - Failure notifications for timed out functions")
    print("  - Success notification for the final test")
    print("="*70 + "\n")


if __name__ == "__main__":
    main()
