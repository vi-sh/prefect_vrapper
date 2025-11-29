"""
Configuration for timeout decorator.
"""

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class TimeoutConfig:
    """
    Configuration for timeout decorator.
    
    Attributes:
        timeout_seconds: Maximum execution time in seconds before cancellation
        cancel_on_timeout: Whether to cancel the flow/task or just raise exception
        cleanup_callback: Optional callback function to run before timeout cancellation
    """
    timeout_seconds: int
    cancel_on_timeout: bool = True
    cleanup_callback: Optional[callable] = None
    
    @classmethod
    def from_env(cls) -> "TimeoutConfig":
        """
        Create TimeoutConfig from environment variables.
        
        Environment variables:
            TIMEOUT_SECONDS: Default timeout in seconds
            TIMEOUT_CANCEL_ON_TIMEOUT: Whether to cancel on timeout (true/false)
        
        Returns:
            TimeoutConfig instance
        """
        return cls(
            timeout_seconds=int(os.getenv("TIMEOUT_SECONDS", "3600")),
            cancel_on_timeout=os.getenv("TIMEOUT_CANCEL_ON_TIMEOUT", "true").lower() == "true"
        )


# Global default configuration
_global_config: Optional[TimeoutConfig] = None


def set_global_config(config: TimeoutConfig) -> None:
    """
    Set global timeout configuration.
    
    Args:
        config: TimeoutConfig instance to use as global default
    """
    global _global_config
    _global_config = config


def get_global_config() -> Optional[TimeoutConfig]:
    """
    Get global timeout configuration.
    
    Returns:
        Global TimeoutConfig if set, None otherwise
    """
    return _global_config
