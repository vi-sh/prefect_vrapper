"""
Configuration for cache decorator.
"""

import os
from dataclasses import dataclass
from typing import Optional, Callable


@dataclass
class CacheConfig:
    """
    Configuration for cache decorator.
    
    Attributes:
        ttl: Time-to-live in seconds (None = cache for entire flow run)
        enabled: Whether caching is enabled
        key_func: Optional custom function to generate cache keys
    """
    ttl: Optional[int] = None  # None = cache for entire flow duration
    enabled: bool = True
    key_func: Optional[Callable] = None
    
    @classmethod
    def from_env(cls) -> "CacheConfig":
        """
        Create CacheConfig from environment variables.
        
        Environment variables:
            CACHE_TTL: Time-to-live in seconds (optional)
            CACHE_ENABLED: Whether caching is enabled (true/false)
        
        Returns:
            CacheConfig instance
        """
        ttl_str = os.getenv("CACHE_TTL")
        ttl = int(ttl_str) if ttl_str else None
        
        return cls(
            ttl=ttl,
            enabled=os.getenv("CACHE_ENABLED", "true").lower() == "true"
        )


# Global default configuration
_global_config: Optional[CacheConfig] = None


def set_global_config(config: CacheConfig) -> None:
    """
    Set global cache configuration.
    
    Args:
        config: CacheConfig instance to use as global default
    """
    global _global_config
    _global_config = config


def get_global_config() -> Optional[CacheConfig]:
    """
    Get global cache configuration.
    
    Returns:
        Global CacheConfig if set, None otherwise
    """
    return _global_config
