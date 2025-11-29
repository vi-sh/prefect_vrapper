"""
Configuration for retry decorator.
"""

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class RetryConfig:
    """
    Configuration for retry decorator.
    
    Attributes:
        max_attempts: Maximum number of attempts (including initial execution)
        delay: Base delay in seconds between retry attempts
        backoff: Backoff strategy - "fixed", "exponential", or "linear"
        max_delay: Maximum delay in seconds (caps exponential backoff)
    """
    max_attempts: int = 3
    delay: float = 1.0
    backoff: str = "exponential"
    max_delay: float = 60.0
    
    def __post_init__(self):
        """Validate configuration values."""
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.delay < 0:
            raise ValueError("delay must be non-negative")
        if self.backoff not in ["fixed", "exponential", "linear"]:
            raise ValueError("backoff must be 'fixed', 'exponential', or 'linear'")
        if self.max_delay < self.delay:
            raise ValueError("max_delay must be greater than or equal to delay")
    
    @classmethod
    def from_env(cls) -> "RetryConfig":
        """
        Create RetryConfig from environment variables.
        
        Environment variables:
            RETRY_MAX_ATTEMPTS: Maximum number of attempts
            RETRY_DELAY: Base delay in seconds
            RETRY_BACKOFF: Backoff strategy
            RETRY_MAX_DELAY: Maximum delay in seconds
        
        Returns:
            RetryConfig instance
        """
        return cls(
            max_attempts=int(os.getenv("RETRY_MAX_ATTEMPTS", "3")),
            delay=float(os.getenv("RETRY_DELAY", "1.0")),
            backoff=os.getenv("RETRY_BACKOFF", "exponential"),
            max_delay=float(os.getenv("RETRY_MAX_DELAY", "60.0"))
        )


# Global default configuration
_global_config: Optional[RetryConfig] = None


def set_global_config(config: RetryConfig) -> None:
    """
    Set global retry configuration.
    
    Args:
        config: RetryConfig instance to use as global default
    """
    global _global_config
    _global_config = config


def get_global_config() -> Optional[RetryConfig]:
    """
    Get global retry configuration.
    
    Returns:
        Global RetryConfig if set, None otherwise
    """
    return _global_config
