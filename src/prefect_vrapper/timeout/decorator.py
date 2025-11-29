"""
Timeout decorator implementation for Prefect flows and tasks.
"""

import asyncio
import functools
import inspect
from typing import Any, Callable, Optional, TypeVar

from .config import TimeoutConfig, get_global_config
from .exceptions import TimeoutError, TimeoutCancellationError

# Type variable for decorated function
F = TypeVar('F', bound=Callable[..., Any])


def timeout(
    timeout_seconds: Optional[int] = None,
    cancel_on_timeout: bool = True,
    cleanup_callback: Optional[Callable] = None,
    config: Optional[TimeoutConfig] = None
) -> Callable[[F], F]:
    """
    Decorator to enforce timeout on Prefect flows and tasks.
    
    Cancels the flow/task execution if it exceeds the specified timeout.
    Works with both sync and async functions.
    
    Args:
        timeout_seconds: Maximum execution time in seconds. If None, uses config or global config.
        cancel_on_timeout: If True, cancels execution on timeout. If False, raises TimeoutError.
        cleanup_callback: Optional function to call before timeout cancellation.
        config: TimeoutConfig instance. If provided, overrides other parameters.
    
    Returns:
        Decorated function with timeout enforcement
        
    Raises:
        TimeoutError: When timeout is exceeded and cancel_on_timeout is False
        TimeoutCancellationError: When execution is cancelled due to timeout
        
    Examples:
        >>> @timeout(timeout_seconds=30)
        ... @flow
        ... def my_flow():
        ...     time.sleep(60)  # Will be cancelled after 30 seconds
        
        >>> @timeout(timeout_seconds=10, cancel_on_timeout=False)
        ... @task
        ... async def my_task():
        ...     await asyncio.sleep(20)  # Will raise TimeoutError after 10 seconds
    """
    def decorator(func: F) -> F:
        # Determine configuration
        if config is not None:
            cfg = config
        elif timeout_seconds is not None:
            cfg = TimeoutConfig(
                timeout_seconds=timeout_seconds,
                cancel_on_timeout=cancel_on_timeout,
                cleanup_callback=cleanup_callback
            )
        else:
            global_cfg = get_global_config()
            if global_cfg is not None:
                cfg = global_cfg
            else:
                cfg = TimeoutConfig.from_env()
        
        # Handle async functions
        if inspect.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                # Create a task for the function
                task = asyncio.create_task(func(*args, **kwargs))
                
                try:
                    # Use asyncio.wait_for for async timeout
                    result = await asyncio.wait_for(
                        task,
                        timeout=cfg.timeout_seconds
                    )
                    return result
                    
                except asyncio.TimeoutError:
                    # Call cleanup callback if provided
                    if cfg.cleanup_callback:
                        try:
                            if inspect.iscoroutinefunction(cfg.cleanup_callback):
                                await cfg.cleanup_callback()
                            else:
                                cfg.cleanup_callback()
                        except Exception:
                            pass  # Don't let cleanup errors mask timeout
                    
                    # Cancel the specific task if requested
                    if cfg.cancel_on_timeout:
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass  # Expected cancellation
                        
                        raise TimeoutCancellationError(
                            timeout_seconds=cfg.timeout_seconds,
                            function_name=func.__name__
                        )
                    else:
                        raise TimeoutError(
                            timeout_seconds=cfg.timeout_seconds,
                            function_name=func.__name__
                        )
            
            return async_wrapper
        
        # Handle sync functions
        else:
            @functools.wraps(func)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                import threading
                
                result_container = {"result": None, "error": None, "completed": False}
                
                def target():
                    try:
                        result_container["result"] = func(*args, **kwargs)
                        result_container["completed"] = True
                    except Exception as e:
                        result_container["error"] = e
                        result_container["completed"] = True
                
                # Run function in a thread with timeout
                thread = threading.Thread(target=target, daemon=True)
                thread.start()
                thread.join(timeout=cfg.timeout_seconds)
                
                # Check if thread is still alive (timeout occurred)
                if thread.is_alive():
                    # Call cleanup callback if provided
                    if cfg.cleanup_callback:
                        try:
                            cfg.cleanup_callback()
                        except Exception:
                            pass
                    
                    # Thread is still running - timeout occurred
                    if cfg.cancel_on_timeout:
                        raise TimeoutCancellationError(
                            timeout_seconds=cfg.timeout_seconds,
                            function_name=func.__name__
                        )
                    else:
                        raise TimeoutError(
                            timeout_seconds=cfg.timeout_seconds,
                            function_name=func.__name__
                        )
                
                # Check if function raised an error
                if result_container["error"] is not None:
                    raise result_container["error"]
                
                return result_container["result"]
            
            return sync_wrapper
    
    return decorator
