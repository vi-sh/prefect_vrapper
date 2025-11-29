"""
Retry decorator implementation for Prefect flows and tasks.
"""

import asyncio
import functools
import inspect
import time
from typing import Any, Callable, Optional, TypeVar, List, Dict
from datetime import datetime

from .config import RetryConfig, get_global_config
from .exceptions import MaxRetriesExceeded

# Type variable for decorated function
F = TypeVar('F', bound=Callable[..., Any])


# Thread-local storage for retry metadata
import threading
_retry_context = threading.local()


def get_retry_metadata() -> Optional[Dict[str, Any]]:
    """
    Get retry metadata from the current execution context.
    
    Returns:
        Dictionary with retry history or None if not in retry context
    """
    return getattr(_retry_context, 'metadata', None)


def _set_retry_metadata(metadata: Dict[str, Any]) -> None:
    """Set retry metadata in thread-local storage."""
    _retry_context.metadata = metadata


def _clear_retry_metadata() -> None:
    """Clear retry metadata from thread-local storage."""
    if hasattr(_retry_context, 'metadata'):
        delattr(_retry_context, 'metadata')


def _calculate_delay(attempt: int, base_delay: float, backoff: str, max_delay: float) -> float:
    """
    Calculate delay for next retry attempt.
    
    Args:
        attempt: Current attempt number (0-indexed)
        base_delay: Base delay in seconds
        backoff: Backoff strategy ("fixed", "exponential", "linear")
        max_delay: Maximum delay in seconds
    
    Returns:
        Delay in seconds
    """
    if backoff == "fixed":
        delay = base_delay
    elif backoff == "exponential":
        delay = base_delay * (2 ** attempt)
    elif backoff == "linear":
        delay = base_delay * (attempt + 1)
    else:
        delay = base_delay
    
    # Cap at max_delay
    return min(delay, max_delay)


def retry(
    max_attempts: Optional[int] = None,
    delay: Optional[float] = None,
    backoff: Optional[str] = None,
    max_delay: Optional[float] = None,
    config: Optional[RetryConfig] = None
) -> Callable[[F], F]:
    """
    Decorator to retry function execution on failure.
    
    Automatically retries when any exception occurs, with configurable
    delay and backoff strategies.
    
    Args:
        max_attempts: Maximum number of attempts (including initial). Default: 3
        delay: Base delay in seconds between retries. Default: 1.0
        backoff: Backoff strategy - "fixed", "exponential", "linear". Default: "exponential"
        max_delay: Maximum delay in seconds (caps exponential backoff). Default: 60.0
        config: RetryConfig instance. If provided, overrides other parameters.
    
    Returns:
        Decorated function with retry logic
        
    Raises:
        MaxRetriesExceeded: When all retry attempts are exhausted
        
    Examples:
        >>> @retry(max_attempts=3, delay=2)
        ... @flow
        ... def my_flow():
        ...     # Will retry up to 3 times with 2 second delay
        ...     api_call()
        
        >>> @retry(max_attempts=5, backoff="exponential")
        ... @task
        ... async def my_task():
        ...     # Will retry with exponential backoff: 1s, 2s, 4s, 8s, 16s
        ...     await fetch_data()
    """
    def decorator(func: F) -> F:
        # Determine configuration
        if config is not None:
            cfg = config
        elif max_attempts is not None or delay is not None or backoff is not None:
            cfg = RetryConfig(
                max_attempts=max_attempts or 3,
                delay=delay if delay is not None else 1.0,
                backoff=backoff or "exponential",
                max_delay=max_delay if max_delay is not None else 60.0
            )
        else:
            global_cfg = get_global_config()
            if global_cfg is not None:
                cfg = global_cfg
            else:
                cfg = RetryConfig.from_env()
        
        # Handle async functions
        if inspect.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                last_exception = None
                retry_history: List[Dict[str, Any]] = []
                start_time = datetime.now()
                
                for attempt in range(cfg.max_attempts):
                    attempt_start = datetime.now()
                    
                    try:
                        result = await func(*args, **kwargs)
                        
                        # Record successful attempt
                        attempt_duration = (datetime.now() - attempt_start).total_seconds()
                        retry_history.append({
                            "attempt": attempt + 1,
                            "status": "success",
                            "duration": attempt_duration,
                            "timestamp": attempt_start.isoformat(),
                            "error": None
                        })
                        
                        # Set retry metadata for notify decorator
                        total_duration = (datetime.now() - start_time).total_seconds()
                        _set_retry_metadata({
                            "retry_count": attempt,  # Number of retries (0 if succeeded first time)
                            "total_attempts": attempt + 1,
                            "max_attempts": cfg.max_attempts,
                            "backoff_strategy": cfg.backoff,
                            "retry_history": retry_history,
                            "total_duration": total_duration,
                            "succeeded_on_attempt": attempt + 1
                        })
                        
                        return result
                        
                    except Exception as e:
                        last_exception = e
                        attempt_duration = (datetime.now() - attempt_start).total_seconds()
                        
                        # Record failed attempt
                        retry_history.append({
                            "attempt": attempt + 1,
                            "status": "failed",
                            "duration": attempt_duration,
                            "timestamp": attempt_start.isoformat(),
                            "error": f"{type(e).__name__}: {str(e)}"
                        })
                        
                        # If this was the last attempt, raise MaxRetriesExceeded
                        if attempt == cfg.max_attempts - 1:
                            # Set retry metadata before raising
                            total_duration = (datetime.now() - start_time).total_seconds()
                            _set_retry_metadata({
                                "retry_count": attempt,
                                "total_attempts": attempt + 1,
                                "max_attempts": cfg.max_attempts,
                                "backoff_strategy": cfg.backoff,
                                "retry_history": retry_history,
                                "total_duration": total_duration,
                                "all_failed": True
                            })
                            
                            raise MaxRetriesExceeded(
                                attempts=cfg.max_attempts,
                                function_name=func.__name__,
                                last_exception=e
                            )
                        
                        # Calculate delay for next retry
                        retry_delay = _calculate_delay(
                            attempt=attempt,
                            base_delay=cfg.delay,
                            backoff=cfg.backoff,
                            max_delay=cfg.max_delay
                        )
                        
                        # Add delay info to history
                        retry_history[-1]["next_retry_delay"] = retry_delay
                        
                        # Log retry attempt (optional - could integrate with notify)
                        print(f"  ⚠️  Attempt {attempt + 1}/{cfg.max_attempts} failed: {type(e).__name__}: {e}")
                        print(f"  ⏳ Retrying in {retry_delay:.1f} seconds...")
                        
                        # Wait before retrying
                        await asyncio.sleep(retry_delay)
                
                # Should never reach here, but just in case
                total_duration = (datetime.now() - start_time).total_seconds()
                _set_retry_metadata({
                    "retry_count": cfg.max_attempts - 1,
                    "total_attempts": cfg.max_attempts,
                    "max_attempts": cfg.max_attempts,
                    "backoff_strategy": cfg.backoff,
                    "retry_history": retry_history,
                    "total_duration": total_duration,
                    "all_failed": True
                })
                
                raise MaxRetriesExceeded(
                    attempts=cfg.max_attempts,
                    function_name=func.__name__,
                    last_exception=last_exception
                )
            
            return async_wrapper
        
        # Handle sync functions
        else:
            @functools.wraps(func)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                last_exception = None
                retry_history: List[Dict[str, Any]] = []
                start_time = datetime.now()
                
                for attempt in range(cfg.max_attempts):
                    attempt_start = datetime.now()
                    
                    try:
                        result = func(*args, **kwargs)
                        
                        # Record successful attempt
                        attempt_duration = (datetime.now() - attempt_start).total_seconds()
                        retry_history.append({
                            "attempt": attempt + 1,
                            "status": "success",
                            "duration": attempt_duration,
                            "timestamp": attempt_start.isoformat(),
                            "error": None
                        })
                        
                        # Set retry metadata for notify decorator
                        total_duration = (datetime.now() - start_time).total_seconds()
                        _set_retry_metadata({
                            "retry_count": attempt,  # Number of retries (0 if succeeded first time)
                            "total_attempts": attempt + 1,
                            "max_attempts": cfg.max_attempts,
                            "backoff_strategy": cfg.backoff,
                            "retry_history": retry_history,
                            "total_duration": total_duration,
                            "succeeded_on_attempt": attempt + 1
                        })
                        
                        return result
                        
                    except Exception as e:
                        last_exception = e
                        attempt_duration = (datetime.now() - attempt_start).total_seconds()
                        
                        # Record failed attempt
                        retry_history.append({
                            "attempt": attempt + 1,
                            "status": "failed",
                            "duration": attempt_duration,
                            "timestamp": attempt_start.isoformat(),
                            "error": f"{type(e).__name__}: {str(e)}"
                        })
                        
                        # If this was the last attempt, raise MaxRetriesExceeded
                        if attempt == cfg.max_attempts - 1:
                            # Set retry metadata before raising
                            total_duration = (datetime.now() - start_time).total_seconds()
                            _set_retry_metadata({
                                "retry_count": attempt,
                                "total_attempts": attempt + 1,
                                "max_attempts": cfg.max_attempts,
                                "backoff_strategy": cfg.backoff,
                                "retry_history": retry_history,
                                "total_duration": total_duration,
                                "all_failed": True
                            })
                            
                            raise MaxRetriesExceeded(
                                attempts=cfg.max_attempts,
                                function_name=func.__name__,
                                last_exception=e
                            )
                        
                        # Calculate delay for next retry
                        retry_delay = _calculate_delay(
                            attempt=attempt,
                            base_delay=cfg.delay,
                            backoff=cfg.backoff,
                            max_delay=cfg.max_delay
                        )
                        
                        # Add delay info to history
                        retry_history[-1]["next_retry_delay"] = retry_delay
                        
                        # Log retry attempt
                        print(f"  ⚠️  Attempt {attempt + 1}/{cfg.max_attempts} failed: {type(e).__name__}: {e}")
                        print(f"  ⏳ Retrying in {retry_delay:.1f} seconds...")
                        
                        # Wait before retrying
                        time.sleep(retry_delay)
                
                # Should never reach here, but just in case
                total_duration = (datetime.now() - start_time).total_seconds()
                _set_retry_metadata({
                    "retry_count": cfg.max_attempts - 1,
                    "total_attempts": cfg.max_attempts,
                    "max_attempts": cfg.max_attempts,
                    "backoff_strategy": cfg.backoff,
                    "retry_history": retry_history,
                    "total_duration": total_duration,
                    "all_failed": True
                })
                
                raise MaxRetriesExceeded(
                    attempts=cfg.max_attempts,
                    function_name=func.__name__,
                    last_exception=last_exception
                )
            
            return sync_wrapper
    
    return decorator
