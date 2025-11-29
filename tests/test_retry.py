"""
Unit tests for retry decorator.
"""

import asyncio
import time
import pytest
from prefect_vrapper import retry, RetryConfig
from prefect_vrapper.retry.exceptions import MaxRetriesExceeded


def test_retry_config_creation():
    """Test RetryConfig creation."""
    config = RetryConfig(max_attempts=5, delay=2.0, backoff="exponential")
    assert config.max_attempts == 5
    assert config.delay == 2.0
    assert config.backoff == "exponential"
    assert config.max_delay == 60.0


def test_retry_config_validation():
    """Test RetryConfig validation."""
    with pytest.raises(ValueError):
        RetryConfig(max_attempts=0)  # Must be at least 1
    
    with pytest.raises(ValueError):
        RetryConfig(delay=-1)  # Must be non-negative
    
    with pytest.raises(ValueError):
        RetryConfig(backoff="invalid")  # Invalid backoff strategy


def test_retry_config_from_env(monkeypatch):
    """Test RetryConfig.from_env()."""
    monkeypatch.setenv("RETRY_MAX_ATTEMPTS", "5")
    monkeypatch.setenv("RETRY_DELAY", "2.5")
    monkeypatch.setenv("RETRY_BACKOFF", "linear")
    
    config = RetryConfig.from_env()
    assert config.max_attempts == 5
    assert config.delay == 2.5
    assert config.backoff == "linear"


def test_sync_retry_success_first_attempt():
    """Test sync function succeeds on first attempt."""
    call_count = {"value": 0}
    
    @retry(max_attempts=3, delay=0.1)
    def successful_function():
        call_count["value"] += 1
        return "success"
    
    result = successful_function()
    assert result == "success"
    assert call_count["value"] == 1


def test_sync_retry_success_after_failures():
    """Test sync function succeeds after retries."""
    call_count = {"value": 0}
    
    @retry(max_attempts=3, delay=0.1, backoff="fixed")
    def flaky_function():
        call_count["value"] += 1
        if call_count["value"] < 3:
            raise ConnectionError("Connection failed")
        return "success"
    
    result = flaky_function()
    assert result == "success"
    assert call_count["value"] == 3


def test_sync_retry_exhausted():
    """Test sync function fails after all retries."""
    call_count = {"value": 0}
    
    @retry(max_attempts=3, delay=0.1)
    def always_fails():
        call_count["value"] += 1
        raise ValueError("Always fails")
    
    with pytest.raises(MaxRetriesExceeded) as exc_info:
        always_fails()
    
    assert call_count["value"] == 3
    assert "failed after 3 attempts" in str(exc_info.value)


@pytest.mark.asyncio
async def test_async_retry_success_first_attempt():
    """Test async function succeeds on first attempt."""
    call_count = {"value": 0}
    
    @retry(max_attempts=3, delay=0.1)
    async def successful_async_function():
        call_count["value"] += 1
        await asyncio.sleep(0.01)
        return "success"
    
    result = await successful_async_function()
    assert result == "success"
    assert call_count["value"] == 1


@pytest.mark.asyncio
async def test_async_retry_success_after_failures():
    """Test async function succeeds after retries."""
    call_count = {"value": 0}
    
    @retry(max_attempts=4, delay=0.1, backoff="exponential")
    async def flaky_async_function():
        call_count["value"] += 1
        await asyncio.sleep(0.01)
        if call_count["value"] < 3:
            raise ConnectionError("Connection failed")
        return "success"
    
    result = await flaky_async_function()
    assert result == "success"
    assert call_count["value"] == 3


@pytest.mark.asyncio
async def test_async_retry_exhausted():
    """Test async function fails after all retries."""
    call_count = {"value": 0}
    
    @retry(max_attempts=3, delay=0.1)
    async def always_fails_async():
        call_count["value"] += 1
        await asyncio.sleep(0.01)
        raise ValueError("Always fails")
    
    with pytest.raises(MaxRetriesExceeded) as exc_info:
        await always_fails_async()
    
    assert call_count["value"] == 3
    assert "failed after 3 attempts" in str(exc_info.value)


def test_exponential_backoff():
    """Test exponential backoff timing."""
    from prefect_vrapper.retry.decorator import _calculate_delay
    
    # Exponential: delay * 2^attempt
    assert _calculate_delay(0, 1.0, "exponential", 60.0) == 1.0   # 1 * 2^0
    assert _calculate_delay(1, 1.0, "exponential", 60.0) == 2.0   # 1 * 2^1
    assert _calculate_delay(2, 1.0, "exponential", 60.0) == 4.0   # 1 * 2^2
    assert _calculate_delay(3, 1.0, "exponential", 60.0) == 8.0   # 1 * 2^3


def test_linear_backoff():
    """Test linear backoff timing."""
    from prefect_vrapper.retry.decorator import _calculate_delay
    
    # Linear: delay * (attempt + 1)
    assert _calculate_delay(0, 2.0, "linear", 60.0) == 2.0   # 2 * 1
    assert _calculate_delay(1, 2.0, "linear", 60.0) == 4.0   # 2 * 2
    assert _calculate_delay(2, 2.0, "linear", 60.0) == 6.0   # 2 * 3


def test_fixed_backoff():
    """Test fixed backoff timing."""
    from prefect_vrapper.retry.decorator import _calculate_delay
    
    # Fixed: always same delay
    assert _calculate_delay(0, 3.0, "fixed", 60.0) == 3.0
    assert _calculate_delay(1, 3.0, "fixed", 60.0) == 3.0
    assert _calculate_delay(5, 3.0, "fixed", 60.0) == 3.0


def test_max_delay_cap():
    """Test that delays are capped at max_delay."""
    from prefect_vrapper.retry.decorator import _calculate_delay
    
    # Exponential would be 64, but capped at 30
    assert _calculate_delay(6, 1.0, "exponential", 30.0) == 30.0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
