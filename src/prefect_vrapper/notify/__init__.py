"""Notify - Decorator-based notification wrapper for Python functions.

This package provides a simple @notify decorator to add automatic failure and 
long-running alerts to any Python function via webhooks (Teams, Slack, etc.).
Works with Prefect flows, regular functions, class methods, and more.

Author: vish
License: MIT
"""

from . import decorator, alert_utils  # Import modules first
from .decorator import notify
from .config import NotifyConfig, set_default_config, get_default_config

__version__ = "0.1.0"
__author__ = "vish"
__license__ = "MIT"
__all__ = ["notify", "NotifyConfig", "set_default_config", "get_default_config", "decorator", "alert_utils"]
