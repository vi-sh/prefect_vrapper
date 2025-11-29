"""
Unit tests for notify decorator.
"""

import sys
import pytest
from unittest.mock import Mock, patch, MagicMock
from prefect_vrapper import notify, NotifyConfig
from prefect_vrapper.notify.config import get_default_config, set_default_config

# Import modules through sys.modules to avoid __init__.py shadowing
from prefect_vrapper.notify import decorator, alert_utils
from prefect_vrapper.retry import decorator as retry_decorator_import
from prefect_vrapper.cache import storage as cache_storage_import
import prefect_vrapper.retry as retry_module_import
import prefect_vrapper.cache as cache_module_import
notify_decorator_module = sys.modules['prefect_vrapper.notify.decorator']
alert_utils_module = sys.modules['prefect_vrapper.notify.alert_utils']
retry_decorator_module = sys.modules['prefect_vrapper.retry.decorator']
retry_module = sys.modules['prefect_vrapper.retry']
cache_storage_module = sys.modules['prefect_vrapper.cache.storage']
cache_module = sys.modules['prefect_vrapper.cache']


def test_notify_config_creation():
    """Test NotifyConfig creation."""
    config = NotifyConfig(
        webhook_url="https://test-webhook.com",
        timeout_threshold=100,
        flow_run_base_url="https://prefect.example.com"
    )
    assert config.webhook_url == "https://test-webhook.com"
    assert config.timeout_threshold == 100
    assert config.flow_run_base_url == "https://prefect.example.com"
    assert config.max_message_chars == 300


def test_notify_config_from_env(monkeypatch):
    """Test NotifyConfig.from_env()."""
    monkeypatch.setenv("WEBHOOK_URL", "https://env-webhook.com")
    monkeypatch.setenv("NOTIFY_TIMEOUT_THRESHOLD", "500")
    monkeypatch.setenv("PREFECT_FLOW_RUN_URL", "https://prefect.env.com")
    
    config = NotifyConfig.from_env()
    assert config.webhook_url == "https://env-webhook.com"
    assert config.timeout_threshold == 500
    assert config.flow_run_base_url == "https://prefect.env.com"


def test_global_config():
    """Test global configuration management."""
    custom_config = NotifyConfig(
        webhook_url="https://global-webhook.com",
        timeout_threshold=200
    )
    
    set_default_config(custom_config)
    retrieved_config = get_default_config()
    
    assert retrieved_config.webhook_url == "https://global-webhook.com"
    assert retrieved_config.timeout_threshold == 200


def test_notify_decorator_applies():
    """Test that the notify decorator can be applied."""
    
    @notify(webhook_url="https://test.com")
    def test_function():
        return "test"
    
    # The decorator should wrap the function
    assert callable(test_function)
    assert test_function.__name__ == "test_function"


@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_on_success(mock_send_alert):
    """Test notification is sent on successful execution."""
    mock_send_alert.return_value = True

    @notify(webhook_url="https://test.com", notify_on_success=True)
    def successful_function():
        return "success"

    result = successful_function()

    assert result == "success"
    # Should send success notification
    assert mock_send_alert.called
    call_kwargs = mock_send_alert.call_args[1]
    assert call_kwargs['flow_name'] == 'successful_function'
    assert call_kwargs['flow_run_state'] == 'Completed'
@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_on_failure(mock_send_alert):
    """Test notification is sent on failure."""
    mock_send_alert.return_value = True

    @notify(webhook_url="https://test.com")
    def failing_function():
        raise ValueError("Test error")

    with pytest.raises(ValueError):
        failing_function()

    # Should send failure notification
    assert mock_send_alert.called
    call_kwargs = mock_send_alert.call_args[1]
    assert call_kwargs['flow_name'] == 'failing_function'
    assert call_kwargs['flow_run_state'] == 'Failed'
    assert 'Test error' in str(call_kwargs['flow_run_exception'])
@patch.object(alert_utils_module, 'send_flow_run_alert')
def test_notify_no_success_notification_by_default(mock_send_alert):
    """Test no notification on success by default."""
    
    @notify(webhook_url="https://test.com", notify_on_success=False)
    def successful_function():
        return "success"
    
    result = successful_function()
    
    assert result == "success"
    # Should NOT send notification
    assert not mock_send_alert.called


@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_with_extra_metadata(mock_send_alert):
    """Test notify with extra metadata."""
    mock_send_alert.return_value = True
    
    @notify(
        webhook_url="https://test.com",
        environment="test",
        team="data-engineering",
        version="1.0.0"
    )
    def function_with_metadata():
        raise ValueError("Test error")
    
    with pytest.raises(ValueError):
        function_with_metadata()
    
    # Verify alert was sent
    assert mock_send_alert.called
    
    # Verify extra metadata was included in the call
    call_kwargs = mock_send_alert.call_args[1]
    extra_facts = call_kwargs.get('extra', {})
    
    assert 'environment' in extra_facts
    assert 'team' in extra_facts
    assert 'version' in extra_facts
    assert extra_facts['environment'] == 'test'
    assert extra_facts['team'] == 'data-engineering'
    assert extra_facts['version'] == '1.0.0'


@pytest.mark.asyncio
@patch.object(notify_decorator_module, 'send_flow_run_alert')
async def test_notify_async_function_success(mock_send_alert):
    """Test notify with async function on success."""
    mock_send_alert.return_value = True

    @notify(webhook_url="https://test.com", notify_on_success=True)
    async def async_successful_function():
        return "async success"

    result = await async_successful_function()

    assert result == "async success"
    assert mock_send_alert.called
@pytest.mark.asyncio
@patch.object(notify_decorator_module, 'send_flow_run_alert')
async def test_notify_async_function_failure(mock_send_alert):
    """Test notify with async function on failure."""
    mock_send_alert.return_value = True

    @notify(webhook_url="https://test.com")
    async def async_failing_function():
        raise ConnectionError("Async test error")

    with pytest.raises(ConnectionError):
        await async_failing_function()

    assert mock_send_alert.called
def test_notify_with_config():
    """Test notify decorator with NotifyConfig."""
    config = NotifyConfig(
        webhook_url="https://config-test.com",
        timeout_threshold=300
    )
    
    @notify(config=config)
    def function_with_config():
        return "success"
    
    # Should not raise error
    assert callable(function_with_config)


def test_format_duration():
    """Test duration formatting utility."""
    from prefect_vrapper.notify.alert_utils import format_flow_run_duration
    
    assert format_flow_run_duration(None) == "N/A"
    assert format_flow_run_duration(0) == "0 seconds"
    assert format_flow_run_duration(30) == "30 seconds"
    assert format_flow_run_duration(90) == "1 minutes and 30 seconds"
    assert format_flow_run_duration(3665) == "1 hours, 1 minutes and 5 seconds"
    assert format_flow_run_duration(7322) == "2 hours, 2 minutes and 2 seconds"


def test_truncate_message():
    """Test message truncation utility."""
    from prefect_vrapper.notify.alert_utils import truncate_message
    
    short_msg = "Short message"
    long_msg = "A" * 500
    
    # Short message should not be truncated
    assert truncate_message(short_msg, 100) == short_msg
    
    # Long message should be truncated
    truncated = truncate_message(long_msg, 100)
    assert len(truncated) == 100
    assert truncated.endswith("...")
    
    # Exactly at limit should not be truncated
    exact_msg = "B" * 100
    assert truncate_message(exact_msg, 100) == exact_msg


def test_determine_alert_type():
    """Test alert type determination."""
    from prefect_vrapper.notify.alert_utils import determine_alert_metadata, FlowRunMetadata, AlertType
    from prefect_vrapper.notify.config import NotifyConfig
    
    config = NotifyConfig(
        webhook_url="https://test.com",
        timeout_threshold=100
    )
    
    # Success case
    flow_info_success = FlowRunMetadata(
        flow_name="test_flow",
        flow_run_name="test_run",
        state="Completed",
        duration_seconds=10
    )
    metadata_success = determine_alert_metadata(flow_info_success, config, notify_on_success=True)
    assert metadata_success.alert_type == AlertType.SUCCESS
    assert metadata_success.status_value == "✅ Succeeded"
    
    # Failure case
    flow_info_failed = FlowRunMetadata(
        flow_name="test_flow",
        flow_run_name="test_run",
        state="Failed",
        exception=ValueError("Test error"),
        duration_seconds=10
    )
    metadata_failed = determine_alert_metadata(flow_info_failed, config)
    assert metadata_failed.alert_type == AlertType.FAILED
    assert metadata_failed.status_value == "❌ Failed"
    
    # Long-running case
    flow_info_long = FlowRunMetadata(
        flow_name="test_flow",
        flow_run_name="test_run",
        state="Completed",
        duration_seconds=200
    )
    metadata_long = determine_alert_metadata(flow_info_long, config)
    assert metadata_long.alert_type == AlertType.LONG_RUNNING
    assert metadata_long.status_value == "⚠️ Succeeded (Long Running)"


@patch.object(alert_utils_module.requests, 'post')
def test_send_alert_makes_request(mock_post):
    """Test that send_flow_run_alert makes HTTP request."""
    from prefect_vrapper.notify.alert_utils import send_flow_run_alert
    
    mock_response = Mock()
    mock_response.status_code = 200
    mock_post.return_value = mock_response
    
    config = NotifyConfig(
        webhook_url="https://webhook.example.com",
        timeout_threshold=300
    )
    
    result = send_flow_run_alert(
        flow_name="test_flow",
        flow_run_name="test_run",
        flow_run_id="test-id-123",
        flow_run_state="Failed",
        flow_run_exception=Exception("Test error"),
        flow_run_duration=10,
        extra={},
        config=config
    )
    
    # Verify POST request was made
    assert mock_post.called
    call_args = mock_post.call_args
    assert "https://webhook.example.com" in call_args[0]


def test_notify_preserves_function_attributes():
    """Test that decorator preserves function attributes."""
    
    @notify(webhook_url="https://test.com")
    def documented_function():
        """This is a documented function."""
        return "result"
    
    assert documented_function.__name__ == "documented_function"
    assert documented_function.__doc__ == "This is a documented function."


@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_exception_propagates(mock_send_alert):
    """Test that exceptions are propagated after notification."""
    mock_send_alert.return_value = True

    @notify(webhook_url="https://test.com")
    def function_that_raises():
        raise RuntimeError("Critical error")

    # Exception should be raised
    with pytest.raises(RuntimeError) as exc_info:
        function_that_raises()

    assert str(exc_info.value) == "Critical error"
    # But notification should still be sent
    assert mock_send_alert.called


@patch.object(retry_module, 'get_retry_metadata')
@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_with_include_stats_retry(mock_send_alert, mock_get_retry):
    """Test notify with include_stats collecting retry stats."""
    mock_send_alert.return_value = True
    
    # Mock retry metadata - return this BEFORE the decorator is applied
    mock_get_retry.return_value = {
        'total_attempts': 3,
        'retry_count': 2,
        'succeeded_on_attempt': 3,
        'backoff_strategy': 'exponential',
        'all_failed': False
    }
    
    @notify(webhook_url="https://test.com", include_stats=['retry'], notify_on_success=True)
    def function_with_retry():
        return "success"
    
    result = function_with_retry()
    assert result == "success"
    
    # Verify notification was sent
    assert mock_send_alert.called
    
    # Verify stats were included
    call_kwargs = mock_send_alert.call_args[1]
    extra = call_kwargs.get('extra', {})
    
    # Should have decorator_stats with retry info
    assert 'decorator_stats' in extra
    assert 'retry' in extra['decorator_stats']
    assert extra['decorator_stats']['retry']['total_attempts'] == 3
    assert extra['decorator_stats']['retry']['retry_count'] == 2


@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_without_include_stats(mock_send_alert):
    """Test notify without include_stats doesn't collect stats."""
    mock_send_alert.return_value = True
    
    # Mock retry metadata exists but shouldn't be in decorator_stats
    mock_retry_metadata = {
        'total_attempts': 3,
        'retry_count': 2
    }
    
    with patch.object(retry_decorator_module, 'get_retry_metadata', return_value=mock_retry_metadata):
        @notify(webhook_url="https://test.com")  # No include_stats
        def function_without_stats():
            return "success"
        
        result = function_without_stats()
        assert result == "success"
        
        # Verify notification was sent
        assert mock_send_alert.called
        
        # Verify decorator_stats NOT included
        call_kwargs = mock_send_alert.call_args[1]
        extra = call_kwargs.get('extra', {})
        
        # Should NOT have decorator_stats
        assert 'decorator_stats' not in extra


@patch.object(cache_module, 'get_cache_stats')
@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_with_include_stats_cache(mock_send_alert, mock_get_cache):
    """Test notify with include_stats collecting cache stats."""
    mock_send_alert.return_value = True
    
    # Mock cache stats
    mock_get_cache.return_value = {
        'functions': {
            'test_function': {'hits': 8, 'misses': 2}
        },
        'summary': {
            'total_hits': 8,
            'total_misses': 2,
            'hit_rate': '80.0%'
        }
    }
    
    @notify(webhook_url="https://test.com", include_stats=['cache'], notify_on_success=True)
    def function_with_cache():
        return "success"
    
    result = function_with_cache()
    assert result == "success"
    
    # Verify notification was sent
    assert mock_send_alert.called
    
    # Verify stats were included
    call_kwargs = mock_send_alert.call_args[1]
    extra = call_kwargs.get('extra', {})
    
    # Should have decorator_stats with cache info
    assert 'decorator_stats' in extra
    assert 'cache' in extra['decorator_stats']
    assert extra['decorator_stats']['cache']['summary']['total_hits'] == 8
    assert extra['decorator_stats']['cache']['summary']['total_misses'] == 2
    assert extra['decorator_stats']['cache']['summary']['hit_rate'] == '80.0%'


@patch.object(cache_module, 'get_cache_stats')
@patch.object(retry_module, 'get_retry_metadata')
@patch.object(notify_decorator_module, 'send_flow_run_alert')
def test_notify_with_include_stats_retry_and_cache(mock_send_alert, mock_get_retry, mock_get_cache):
    """Test notify with include_stats collecting both retry and cache stats."""
    mock_send_alert.return_value = True
    
    # Mock retry metadata
    mock_get_retry.return_value = {
        'total_attempts': 2,
        'retry_count': 1,
        'succeeded_on_attempt': 2,
        'backoff_strategy': 'fixed',
        'all_failed': False
    }
    
    # Mock cache stats
    mock_get_cache.return_value = {
        'functions': {
            'combined_function': {'hits': 15, 'misses': 5}
        },
        'summary': {
            'total_hits': 15,
            'total_misses': 5,
            'hit_rate': '75.0%'
        }
    }
    
    @notify(webhook_url="https://test.com", include_stats=['retry', 'cache'], notify_on_success=True)
    def combined_function():
        return "success"
    
    result = combined_function()
    assert result == "success"
    
    # Verify notification was sent
    assert mock_send_alert.called
    
    # Verify both stats were included
    call_kwargs = mock_send_alert.call_args[1]
    extra = call_kwargs.get('extra', {})
    
    # Should have decorator_stats with both retry and cache
    assert 'decorator_stats' in extra
    
    # Verify retry stats
    assert 'retry' in extra['decorator_stats']
    assert extra['decorator_stats']['retry']['total_attempts'] == 2
    assert extra['decorator_stats']['retry']['retry_count'] == 1
    
    # Verify cache stats
    assert 'cache' in extra['decorator_stats']
    assert extra['decorator_stats']['cache']['summary']['total_hits'] == 15
    assert extra['decorator_stats']['cache']['summary']['hit_rate'] == '75.0%'


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
