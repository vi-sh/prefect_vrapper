"""
Timeout decorator for Prefect flows and tasks.

Provides a decorator to enforce execution time limits on Prefect flows and tasks,
automatically canceling them when the timeout is exceeded.

Author: vish
License: MIT
"""

from .decorator import timeout
from .config import TimeoutConfig, set_global_config, get_global_config

__version__ = "0.1.0"
__author__ = "vish"
__license__ = "MIT"
__all__ = ["timeout", "TimeoutConfig", "set_global_config", "get_global_config"]
