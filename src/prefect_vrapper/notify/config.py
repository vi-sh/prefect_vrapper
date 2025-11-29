"""Configuration management for prefect-notify."""

import os
from typing import Optional, Any
from dataclasses import dataclass


@dataclass
class NotifyConfig:
    """Configuration for notification settings.
    
    Attributes:
        webhook_url: The webhook URL for sending notifications (Teams, Slack, etc.)
        flow_run_base_url: Base URL to construct Prefect flow run links
        timeout_threshold: Threshold in seconds for long-running flow alerts
        max_message_chars: Maximum characters for error messages
        include_stats: List of decorator names to include stats from (e.g., ['retry', 'cache', 'timeout'])
    """
    
    webhook_url: Optional[str] = None
    flow_run_base_url: Optional[str] = None
    timeout_threshold: int = 240  # 4 minutes default
    max_message_chars: int = 300
    include_stats: Optional[list] = None
    
    def __post_init__(self):
        """Load from environment variables if not explicitly set."""
        if self.webhook_url is None:
            self.webhook_url = os.getenv("WEBHOOK_URL", "")
        
        if self.flow_run_base_url is None:
            self.flow_run_base_url = os.getenv("PREFECT_FLOW_RUN_URL", "")
    
    @classmethod
    def from_env(cls) -> "NotifyConfig":
        """Create a configuration instance from environment variables.
        
        Environment variables:
            WEBHOOK_URL: Webhook URL for notifications
            PREFECT_FLOW_RUN_URL: Base URL for Prefect flow runs
            NOTIFY_TIMEOUT_THRESHOLD: Threshold for long-running alerts (seconds)
            NOTIFY_MAX_MESSAGE_CHARS: Maximum message length
        
        Returns:
            NotifyConfig instance
        """
        return cls(
            webhook_url=os.getenv("WEBHOOK_URL"),
            flow_run_base_url=os.getenv("PREFECT_FLOW_RUN_URL"),
            timeout_threshold=int(os.getenv("NOTIFY_TIMEOUT_THRESHOLD", "240")),
            max_message_chars=int(os.getenv("NOTIFY_MAX_MESSAGE_CHARS", "300")),
        )


# Global default configuration
_default_config = NotifyConfig.from_env()


def get_default_config() -> NotifyConfig:
    """Get the default global configuration."""
    return _default_config


def set_default_config(config: NotifyConfig) -> None:
    """Set the default global configuration."""
    global _default_config
    _default_config = config
