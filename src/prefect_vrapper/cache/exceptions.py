"""
Exceptions for cache decorator.
"""


class CacheError(Exception):
    """Base exception for cache-related errors."""
    pass


class CacheKeyError(CacheError):
    """Raised when cache key generation fails."""
    pass
