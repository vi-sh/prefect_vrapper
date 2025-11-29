"""Decorator for adding notifications to Prefect flows."""

import functools
import logging
from typing import Optional, Callable, Dict, Any
from datetime import datetime

from .alert_utils import send_flow_run_alert
from .config import NotifyConfig, get_default_config

logger = logging.getLogger(__name__)

try:
    from prefect import flow, Flow
    from prefect.context import FlowRunContext
except ImportError:
    logger.error("Prefect is not installed. Please install it to use this decorator.")
    flow = None
    Flow = None
    FlowRunContext = None


def notify(
    webhook_url: Optional[str] = None,
    timeout_threshold: Optional[int] = None,
    notify_on_success: bool = False,
    include_stats: Optional[list] = None,
    config: Optional[NotifyConfig] = None,
    **extra_metadata: Any
) -> Callable:
    """Decorator to add automatic notifications to any Python function or Prefect flow.
    
    This decorator wraps any Python function (including Prefect flows, regular functions,
    methods, API handlers, etc.) and automatically sends notifications when the function
    fails or runs longer than the specified threshold. It captures metadata and allows
    you to add custom metadata via kwargs.
    
    Works with:
    - Prefect flows (captures full flow metadata when available)
    - Regular Python functions
    - Class methods
    - API endpoint handlers
    - Scheduled jobs/cron tasks
    - Any callable Python code
    
    Args:
        webhook_url: Webhook URL for notifications (overrides config/env).
        timeout_threshold: Threshold in seconds for long-running alerts (overrides config).
        notify_on_success: If True, sends notifications even on successful runs.
        include_stats: List of decorator stats to include (e.g., ['retry', 'cache', 'timeout']).
        config: Custom NotifyConfig instance (uses default if not provided).
        **extra_metadata: Additional key-value pairs to include in the notification.
    
    Returns:
        Decorated flow function
        
    Examples:
        With Prefect flows:
        ```python
        from prefect import flow
        from prefect_notify import notify
        
        @flow
        @notify(
            webhook_url="https://your-webhook-url",
            timeout_threshold=300,
            environment="production"
        )
        def my_flow():
            pass
        ```
        
        With regular functions:
        ```python
        from prefect_notify import notify
        
        @notify(
            webhook_url="https://your-webhook-url",
            timeout_threshold=60,
            script="data_processor"
        )
        def process_data():
            # Your processing logic
            pass
        ```
        
        With class methods:
        ```python
        class Pipeline:
            @notify(webhook_url="https://your-webhook-url")
            def run(self):
                pass
        ```
    
    Note:
        The decorator automatically captures:
        - Function/flow name
        - Start time
        - Duration
        - Status (success/failed)
        - Exception details (if failed)
        - Flow run metadata (if called within Prefect flow context)
    """
    
    def decorator(func: Callable) -> Callable:
        """Inner decorator function."""
        
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            """Wrapper function that adds notification logic."""
            
            # Use provided config or default (make a copy to avoid mutation)
            base_config = config or get_default_config()
            
            # Create a new config instance to avoid mutating the original
            notify_config = NotifyConfig(
                webhook_url=webhook_url if webhook_url is not None else base_config.webhook_url,
                flow_run_base_url=base_config.flow_run_base_url,
                timeout_threshold=timeout_threshold if timeout_threshold is not None else base_config.timeout_threshold,
                max_message_chars=base_config.max_message_chars,
                include_stats=include_stats if include_stats is not None else base_config.include_stats
            )
            
            flow_name = func.__name__
            flow_run_name = "unknown"
            flow_run_id = None
            start_time = datetime.now()
            exception = None
            
            # Try to get retry metadata if available
            retry_metadata = None
            try:
                from prefect_vrapper.retry import get_retry_metadata
                retry_metadata = get_retry_metadata()
            except ImportError:
                pass
            
            try:
                # Execute the flow
                result = func(*args, **kwargs)
                
                # Get retry metadata after successful execution
                try:
                    from prefect_vrapper.retry import get_retry_metadata
                    retry_metadata = get_retry_metadata()
                except ImportError:
                    pass
                
                # Get flow run context for metadata
                try:
                    from prefect.context import get_run_context
                    ctx = get_run_context()
                    flow_run_name = ctx.flow_run.name
                    flow_run_id = str(ctx.flow_run.id) if ctx.flow_run.id else None
                    start_time = ctx.flow_run.start_time or start_time
                except Exception as ctx_err:
                    logger.debug(f"Could not get flow run context: {ctx_err}")
                
                # Calculate duration (handle both naive and aware datetimes)
                end_time = datetime.now()
                try:
                    duration = (end_time - start_time).total_seconds()
                except TypeError:
                    # Handle timezone-aware datetime (from Prefect)
                    if hasattr(start_time, 'timestamp'):
                        duration = end_time.timestamp() - start_time.timestamp()
                    else:
                        duration = None
                
                # Add retry metadata to extra_metadata if available
                if retry_metadata:
                    extra_metadata['retry_metadata'] = retry_metadata
                
                # Collect decorator stats if requested
                if include_stats:
                    stats_data = {}
                    
                    # Collect retry stats
                    if 'retry' in include_stats and retry_metadata:
                        stats_data['retry'] = {
                            'total_attempts': retry_metadata.get('total_attempts', 0),
                            'retry_count': retry_metadata.get('retry_count', 0),
                            'succeeded_on_attempt': retry_metadata.get('succeeded_on_attempt'),
                            'backoff_strategy': retry_metadata.get('backoff_strategy', 'unknown'),
                            'all_failed': retry_metadata.get('all_failed', False)
                        }
                    
                    # Collect cache stats (placeholder for future implementation)
                    if 'cache' in include_stats:
                        try:
                            from prefect_vrapper.cache import get_cache_stats
                            cache_stats = get_cache_stats()
                            if cache_stats:
                                stats_data['cache'] = cache_stats
                        except ImportError:
                            pass
                    
                    # Collect timeout stats (placeholder for future implementation)
                    if 'timeout' in include_stats:
                        try:
                            from prefect_vrapper.timeout import get_timeout_stats
                            timeout_stats = get_timeout_stats()
                            if timeout_stats:
                                stats_data['timeout'] = timeout_stats
                        except ImportError:
                            pass
                    
                    # Add stats to metadata if any were collected
                    if stats_data:
                        extra_metadata['decorator_stats'] = stats_data
                
                # Send success/long-running notification
                send_flow_run_alert(
                    flow_name=flow_name,
                    flow_run_name=flow_run_name,
                    flow_run_id=flow_run_id,
                    flow_run_duration=duration,
                    flow_run_state="Completed",
                    start_time=start_time,
                    extra=extra_metadata,
                    config=notify_config,
                    notify_on_success=notify_on_success,
                )
                
                return result
                
            except Exception as e:
                # Capture exception
                exception = e
                
                # Get retry metadata after failure
                try:
                    from prefect_vrapper.retry import get_retry_metadata
                    retry_metadata = get_retry_metadata()
                except ImportError:
                    pass
                
                # Get flow run context for metadata
                try:
                    from prefect.context import get_run_context
                    ctx = get_run_context()
                    flow_run_name = ctx.flow_run.name
                    flow_run_id = str(ctx.flow_run.id) if ctx.flow_run.id else None
                    start_time = ctx.flow_run.start_time or start_time
                except Exception as ctx_err:
                    logger.debug(f"Could not get flow run context: {ctx_err}")
                
                # Calculate duration (handle both naive and aware datetimes)
                end_time = datetime.now()
                try:
                    duration = (end_time - start_time).total_seconds()
                except TypeError:
                    # Handle timezone-aware datetime (from Prefect)
                    if hasattr(start_time, 'timestamp'):
                        duration = end_time.timestamp() - start_time.timestamp()
                    else:
                        duration = None
                
                # Add retry metadata to extra_metadata if available
                if retry_metadata:
                    extra_metadata['retry_metadata'] = retry_metadata
                
                # Collect decorator stats if requested
                if include_stats:
                    stats_data = {}
                    
                    # Collect retry stats
                    if 'retry' in include_stats and retry_metadata:
                        stats_data['retry'] = {
                            'total_attempts': retry_metadata.get('total_attempts', 0),
                            'retry_count': retry_metadata.get('retry_count', 0),
                            'succeeded_on_attempt': retry_metadata.get('succeeded_on_attempt'),
                            'backoff_strategy': retry_metadata.get('backoff_strategy', 'unknown'),
                            'all_failed': retry_metadata.get('all_failed', False)
                        }
                    
                    # Collect cache stats (placeholder for future implementation)
                    if 'cache' in include_stats:
                        try:
                            from prefect_vrapper.cache import get_cache_stats
                            cache_stats = get_cache_stats()
                            if cache_stats:
                                stats_data['cache'] = cache_stats
                        except ImportError:
                            pass
                    
                    # Collect timeout stats (placeholder for future implementation)
                    if 'timeout' in include_stats:
                        try:
                            from prefect_vrapper.timeout import get_timeout_stats
                            timeout_stats = get_timeout_stats()
                            if timeout_stats:
                                stats_data['timeout'] = timeout_stats
                        except ImportError:
                            pass
                    
                    # Add stats to metadata if any were collected
                    if stats_data:
                        extra_metadata['decorator_stats'] = stats_data
                
                # Send failure notification
                send_flow_run_alert(
                    flow_name=flow_name,
                    flow_run_name=flow_run_name,
                    flow_run_id=flow_run_id,
                    flow_run_exception=exception,
                    flow_run_duration=duration,
                    flow_run_state="Failed",
                    start_time=start_time,
                    extra=extra_metadata,
                    config=notify_config,
                    notify_on_success=False,  # Always send on failure
                )
                
                # Re-raise the exception
                raise
        
        return wrapper
    
    return decorator


# Alias for backwards compatibility or alternative naming
flow_notify = notify
