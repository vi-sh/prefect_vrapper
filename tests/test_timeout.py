"""
Unit tests for timeout decorator.
"""

import asyncio
import time
import pytest
from prefect_vrapper import timeout, TimeoutConfig
from prefect_vrapper.timeout.exceptions import TimeoutError, TimeoutCancellationError


def test_timeout_config_creation():
    """Test TimeoutConfig creation."""
    config = TimeoutConfig(timeout_seconds=30)
    assert config.timeout_seconds == 30
    assert config.cancel_on_timeout is True
    assert config.cleanup_callback is None


def test_timeout_config_from_env(monkeypatch):
    """Test TimeoutConfig.from_env()."""
    monkeypatch.setenv("TIMEOUT_SECONDS", "60")
    monkeypatch.setenv("TIMEOUT_CANCEL_ON_TIMEOUT", "false")
    
    config = TimeoutConfig.from_env()
    assert config.timeout_seconds == 60
    assert config.cancel_on_timeout is False


@pytest.mark.asyncio
async def test_async_timeout_success():
    """Test async function completes before timeout."""
    
    @timeout(timeout_seconds=2)
    async def quick_task():
        await asyncio.sleep(0.1)
        return "success"
    
    result = await quick_task()
    assert result == "success"


@pytest.mark.asyncio
async def test_async_timeout_exceeds():
    """Test async function exceeds timeout and is cancelled."""
    
    @timeout(timeout_seconds=1)
    async def slow_task():
        await asyncio.sleep(5)
        return "success"
    
    with pytest.raises(TimeoutCancellationError) as exc_info:
        await slow_task()
    
    assert "was cancelled after exceeding timeout of 1 seconds" in str(exc_info.value)


@pytest.mark.asyncio
async def test_async_timeout_no_cancel():
    """Test async function timeout without cancellation."""
    
    @timeout(timeout_seconds=1, cancel_on_timeout=False)
    async def slow_task():
        await asyncio.sleep(5)
        return "success"
    
    with pytest.raises(TimeoutError) as exc_info:
        await slow_task()
    
    assert "exceeded timeout of 1 seconds" in str(exc_info.value)


@pytest.mark.asyncio
async def test_cleanup_callback_called():
    """Test cleanup callback is invoked on timeout."""
    cleanup_called = {"value": False}
    
    def cleanup():
        cleanup_called["value"] = True
    
    @timeout(timeout_seconds=1, cleanup_callback=cleanup)
    async def slow_task():
        await asyncio.sleep(5)
    
    with pytest.raises(TimeoutCancellationError):
        await slow_task()
    
    assert cleanup_called["value"] is True


def test_timeout_with_config():
    """Test timeout decorator with TimeoutConfig."""
    config = TimeoutConfig(timeout_seconds=5, cancel_on_timeout=True)
    
    @timeout(config=config)
    async def task():
        await asyncio.sleep(0.1)
        return "success"
    
    # Verify the decorator was applied
    assert asyncio.iscoroutinefunction(task)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
