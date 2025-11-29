"""
Standalone test script - No installation required!

Just run: python test_notify.py

This will test the @notify decorator by wrapping a simple function
and sending a notification to your webhook.
"""

import sys
import os
from pathlib import Path

# Add src to path so we can import without installing
# Go up two levels from tests/standalone_features/ to reach project root
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

# Add tests to path for config
sys.path.insert(0, str(Path(__file__).parent.parent))

from prefect_vrapper import notify
import config as test_config

# =============================================================================
# CONFIGURATION - Using centralized test config
# =============================================================================
WEBHOOK_URL = test_config.get_webhook_url(primary=True)
# To use secondary webhook: test_config.get_webhook_url(primary=False)
# Or override with environment variable: TEST_WEBHOOK_URL
# =============================================================================


def test_basic_function():
    """Test 1: Basic function with notification"""
    print("\n" + "="*60)
    print("TEST 1: Basic Function Notification")
    print("="*60)
    
    @notify(
        webhook_url=WEBHOOK_URL,
        timeout_threshold=5,
        test_type="basic_function",
        environment="test",
        description="Testing basic function notification"
    )
    def simple_function():
        """A simple function that succeeds."""
        print("  Running simple function...")
        import time
        time.sleep(2)
        print("  Function completed successfully!")
        return "Success!"
    
    result = simple_function()
    print(f"  Result: {result}")
    print("  ✅ Test completed - check your webhook for notification!")


def test_failing_function():
    """Test 2: Function that fails"""
    print("\n" + "="*60)
    print("TEST 2: Failure Notification")
    print("="*60)
    
    @notify(
        webhook_url=WEBHOOK_URL,
        test_type="failure",
        environment="test",
        description="Testing failure notification"
    )
    def failing_function():
        """A function that will fail."""
        print("  Running function that will fail...")
        import time
        time.sleep(1)
        raise ValueError("This is a test error - everything is working!")
    
    try:
        failing_function()
    except ValueError as e:
        print(f"  Expected error caught: {e}")
        print("  ✅ Failure test completed - check webhook for FAILURE notification!")


def test_long_running_function():
    """Test 3: Long-running function"""
    print("\n" + "="*60)
    print("TEST 3: Long-Running Notification")
    print("="*60)
    
    @notify(
        webhook_url=WEBHOOK_URL,
        timeout_threshold=3,  # Alert if takes > 3 seconds
        test_type="long_running",
        environment="test",
        description="Testing long-running notification"
    )
    def slow_function():
        """A function that runs longer than threshold."""
        print("  Running slow function (will take 5 seconds)...")
        import time
        time.sleep(5)
        print("  Slow function completed!")
        return "Completed"
    
    result = slow_function()
    print(f"  Result: {result}")
    print("  ✅ Long-running test completed - check webhook for WARNING notification!")


def test_with_prefect_flow():
    """Test 4: Prefect flow (if Prefect is installed)"""
    print("\n" + "="*60)
    print("TEST 4: Prefect Flow Notification (Optional)")
    print("="*60)
    
    try:
        from prefect import flow
        
        @flow
        @notify(
            webhook_url=WEBHOOK_URL,
            timeout_threshold=5,
            test_type="prefect_flow",
            environment="test",
            flow_type="test_flow"
        )
        def test_flow():
            """A simple Prefect flow."""
            print("  Running Prefect flow...")
            import time
            time.sleep(2)
            print("  Flow completed!")
            return "Flow success"
        
        result = test_flow()
        print(f"  Result: {result}")
        print("  ✅ Prefect flow test completed - check webhook!")
        
    except ImportError:
        print("  ⚠️  Prefect not installed - skipping this test")
        print("  (This is OK - notify works without Prefect too!)")


def main():
    """Run all tests"""
    print("\n" + "="*60)
    print("  NOTIFY PACKAGE - STANDALONE TEST")
    print("="*60)
    
    # Check webhook URL
    webhook = WEBHOOK_URL or os.getenv("WEBHOOK_URL")
    if not webhook or webhook == "YOUR_WEBHOOK_URL_HERE":
        print("\n❌ ERROR: No webhook URL configured!")
        print("\nPlease either:")
        print("  1. Edit this file and set WEBHOOK_URL variable")
        print("  2. Set environment variable: set WEBHOOK_URL=https://your-webhook-url")
        print("  3. Pass webhook as argument when running")
        return
    
    print(f"\nWebhook URL: {webhook[:50]}...")
    print("\nRunning tests... Each test will send a notification.\n")
    
    # Run tests
    test_basic_function()
    
    input("\nPress Enter to continue to failure test...")
    test_failing_function()
    
    input("\nPress Enter to continue to long-running test...")
    test_long_running_function()
    
    input("\nPress Enter to continue to Prefect flow test (if available)...")
    test_with_prefect_flow()
    
    # Summary
    print("\n" + "="*60)
    print("  ALL TESTS COMPLETED!")
    print("="*60)
    print("\n📬 Check your Teams/Slack channel for notifications!")
    print("\nYou should have received:")
    print("  1. ✅ Success notification (basic function)")
    print("  2. ❌ Failure notification (failing function)")
    print("  3. ⚠️  Long-running notification (slow function)")
    print("  4. ✅ Prefect flow notification (if Prefect installed)")
    print("\n" + "="*60)


if __name__ == "__main__":
    # Allow webhook URL to be passed as command line argument
    if len(sys.argv) > 1:
        WEBHOOK_URL = sys.argv[1]
        print(f"Using webhook URL from command line argument")
    
    main()
